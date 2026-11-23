#!/usr/bin/env python3
"""Isolated Linux candidate-service smoke. Usage: script.py /path/to/candidate

No SSH, production paths, inherited service configuration, or public network use.
A temporary random password is passed only through the child's environment and
HTTP request bodies, never argv/output. Password persistence is explicitly tested
through PUT auth/password with the same temporary password; startup env fallback
alone does not persist credentials. The second start omits the password env.
Both starts verify the v0.4.0 release identity. Authenticated limits start at
zero, are changed and read back, survive the second start, then are reset to zero.
Only JSON check names/booleans and candidate SHA-256 are printed, never raw logs,
HTTP bodies, credentials, tokens, or exception strings.
"""
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time

START_TIMEOUT = 25.0
STOP_TIMEOUT = 20.0
KILL_TIMEOUT = 5.0
HTTP_TIMEOUT = 2.0
MAX_BODY = 1024 * 1024
PUBLIC_HOST = 'candidate-smoke.example:3000'
EXPECTED_VERSION = '0.4.5'
EXPECTED_COMMIT = 'ddf4ee6f1629fd7ccce899ee454cd312b74f99ab'
TEST_LIMITS = (64 * 1024, 256 * 1024)
SETTING_FIELDS = ('publicTrackers', 'maxWorkingTrackers', 'autoResumeInterrupted')


def version_matches(value):
    return (isinstance(value, dict)
            and set(value) == {'version', 'commit', 'dirty'}
            and value.get('version') == EXPECTED_VERSION
            and value.get('commit') == EXPECTED_COMMIT
            and value.get('dirty') is False)


def limits_match(value, expected):
    # bool is an int subclass in Python but is not a valid byte-per-second rate.
    return (isinstance(value, dict)
            and all(type(value.get(key)) is int and value[key] == expected[index]
                    for index, key in enumerate(('uploadLimitBytes', 'downloadLimitBytes'))))


class SmokeFailure(Exception):
    pass


def child_environment(root, password=None, inherited=None):
    inherited = os.environ if inherited is None else inherited
    # Build from scratch: no HOME, proxies, dotenv, XDG, RBITTORRENT_* or inherited
    # RUST_LOG/RUST_LOG_STYLE/RUST_BACKTRACE/LD_PRELOAD. Preserve only library lookup.
    result = {'PATH': '/usr/bin:/bin', 'LANG': 'C.UTF-8', 'NO_COLOR': '1',
              'RUST_LOG': 'off', 'TMPDIR': str(root)}
    if inherited.get('LD_LIBRARY_PATH'):
        result['LD_LIBRARY_PATH'] = inherited['LD_LIBRARY_PATH']
    if password is not None:
        result['RBITTORRENT_SERVICE_PASSWORD'] = password
    return result


def reserve_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


def request(port, path, method='GET', body=None, token=None, host=None):
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=HTTP_TIMEOUT)
    headers = {'Connection': 'close'}
    if host is not None:
        headers['Host'] = host
    if token is not None:
        headers['Authorization'] = 'Bearer ' + token
    data = None
    if body is not None:
        data = json.dumps(body).encode('utf-8')
        headers['Content-Type'] = 'application/json'
    try:
        connection.request(method, path, body=data, headers=headers)
        response = connection.getresponse()
        encoded = response.read(MAX_BODY + 1)
        if len(encoded) > MAX_BODY:
            raise SmokeFailure('oversize_response')
        return response.status, json.loads(encoded) if encoded else None
    finally:
        connection.close()


def stop_child(process, checks, name):
    if process.poll() is not None:
        checks[name] = False  # Unexpected exit, even if its exit code was zero.
        raise SmokeFailure(name)
    process.send_signal(signal.SIGINT)
    try:
        code = process.wait(timeout=STOP_TIMEOUT)
    except subprocess.TimeoutExpired:
        checks[name] = False
        raise SmokeFailure(name)
    checks[name] = code == 0
    if code != 0:
        raise SmokeFailure(name)


def reap_owned_children(children):
    success = True
    for child in children:
        try:
            if child.poll() is None:
                child.kill()  # Popen's still-owned child only; no PID/port scan.
            child.wait(timeout=KILL_TIMEOUT)
        except (OSError, subprocess.TimeoutExpired):
            success = False
    return success


def smoke(binary, root, checks, children):
    password = secrets.token_urlsafe(36)
    state = root / 'state'
    state.mkdir(mode=0o700)

    def require(name, value):
        checks[name] = bool(value)
        if not value:
            raise SmokeFailure(name)

    def call(prefix, name, port, path, expected, method='GET', body=None, token=None, host=None):
        check = prefix + '.' + name
        checks[check] = False
        status, result = request(port, path, method, body, token, host)
        require(check, status == expected)
        return result

    def login(prefix, port):
        result = call(prefix, 'correct_password_login', port, '/api/v1/auth/login', 200,
                      method='POST', body={'password': password}, host=PUBLIC_HOST)
        token = result.get('token') if isinstance(result, dict) else None
        require(prefix + '.login_token_valid', isinstance(token, str) and re.fullmatch(r'[0-9a-f]{64}', token) is not None)
        return token

    for attempt in [1, 2]:
        prefix = 'initial' if attempt == 1 else 'restart_without_password_env'
        port = reserve_port()
        environment = child_environment(root, password if attempt == 1 else None)
        require(prefix + '.environment_isolated',
                not any(key in environment for key in ['HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'HOME', 'LD_PRELOAD'])
                and environment['RUST_LOG'] == 'off'
                and (('RBITTORRENT_SERVICE_PASSWORD' in environment) == (attempt == 1)))
        command = [str(binary), '--listen', '127.0.0.1:' + str(port),
                   '--download-directory', str(state), '--dht-listen', '127.0.0.1:0',
                   '--dht-bootstrap', '127.0.0.1:9']
        checks[prefix + '.started'] = False
        process = subprocess.Popen(command, cwd=root, env=environment,
                                   stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                   stderr=subprocess.DEVNULL, start_new_session=True)
        children.append(process)
        deadline = time.monotonic() + START_TIMEOUT
        ready = False
        while time.monotonic() < deadline:
            if process.poll() is not None:
                break
            try:
                status, result = request(port, '/api/v1/health')
                if process.poll() is None and status == 200 and result == {'status': 'ok'}:
                    ready = True
                    break
            except (OSError, ValueError, http.client.HTTPException):
                pass
            time.sleep(.1)
        require(prefix + '.started', ready)
        require(prefix + '.health', ready)
        body = call(prefix, 'public_host_health', port, '/api/v1/health', 200, host=PUBLIC_HOST)
        require(prefix + '.public_host_health_body', body == {'status': 'ok'})
        version = call(prefix, 'version', port, '/api/v1/version', 200, host=PUBLIC_HOST)
        require(prefix + '.version_identity', version_matches(version))
        status = call(prefix, 'auth_status', port, '/api/v1/auth/status', 200, host=PUBLIC_HOST)
        require(prefix + '.auth_enabled', isinstance(status, dict) and status.get('enabled') is True)
        call(prefix, 'anonymous_torrents_401', port, '/api/v1/torrents', 401, host=PUBLIC_HOST)
        call(prefix, 'incorrect_password_401', port, '/api/v1/auth/login', 401,
             method='POST', body={'password': password + '-incorrect'}, host=PUBLIC_HOST)
        token = login(prefix, port)
        call(prefix, 'anonymous_tracker_stats', port, '/api/v1/discovery/' + 'a' * 40 + '/tracker-stats', 401, host=PUBLIC_HOST)
        call(prefix, 'invalid_tracker_stats_id', port, '/api/v1/discovery/invalid/tracker-stats', 400, token=token, host=PUBLIC_HOST)
        call(prefix, 'unknown_tracker_stats_id', port, '/api/v1/discovery/' + 'a' * 40 + '/tracker-stats', 404, token=token, host=PUBLIC_HOST)
        tasks = call(prefix, 'authenticated_torrents', port, '/api/v1/torrents', 200,
                     token=token, host=PUBLIC_HOST)
        require(prefix + '.empty_task_inventory', tasks == [])
        call(prefix, 'anonymous_startup_401', port, '/api/v1/startup', 401, host=PUBLIC_HOST)
        startup = call(prefix, 'authenticated_startup', port, '/api/v1/startup', 200, token=token, host=PUBLIC_HOST)
        require(prefix + '.startup_ready_empty', startup == {'phase': 'ready', 'total': 0, 'completed': 0, 'failed': 0, 'currentTaskId': None, 'queuedTaskIds': []})
        collector = call(prefix, 'collector_status', port, '/api/v1/collector/status', 200,
                         token=token, host=PUBLIC_HOST)
        require(prefix + '.collector_disabled', isinstance(collector, dict) and collector.get('enabled') is False and collector.get('active') == 0)
        call(prefix, 'anonymous_settings_401', port, '/api/v1/settings', 401, host=PUBLIC_HOST)
        settings = call(prefix, 'authenticated_settings', port, '/api/v1/settings', 200,
                        token=token, host=PUBLIC_HOST)
        require(prefix + '.settings_fields',
                isinstance(settings, dict)
                and settings.get('downloadDirectory') == str(state)
                and isinstance(settings.get('publicTrackers'), list)
                and all(isinstance(value, str) for value in settings['publicTrackers'])
                and type(settings.get('maxWorkingTrackers')) is int
                and settings['maxWorkingTrackers'] > 0
                and type(settings.get('autoResumeInterrupted')) is bool)
        expected_before = (0, 0) if attempt == 1 else TEST_LIMITS
        require(prefix + ('.limits_default_zero' if attempt == 1 else '.limits_persisted'),
                limits_match(settings, expected_before))
        expected_after = TEST_LIMITS if attempt == 1 else (0, 0)
        update = {key: settings[key] for key in SETTING_FIELDS}
        update.update(uploadLimitBytes=expected_after[0], downloadLimitBytes=expected_after[1])
        updated_limits = call(prefix, 'put_limits', port, '/api/v1/settings', 200,
                              method='PUT', body=update, token=token, host=PUBLIC_HOST)
        expected_settings = dict(settings)
        expected_settings.update(uploadLimitBytes=expected_after[0], downloadLimitBytes=expected_after[1])
        require(prefix + '.put_limits_applied',
                limits_match(updated_limits, expected_after) and updated_limits == expected_settings)
        readback = call(prefix, 'readback_limits', port, '/api/v1/settings', 200,
                        token=token, host=PUBLIC_HOST)
        require(prefix + ('.limits_readback' if attempt == 1 else '.limits_reset_zero'),
                limits_match(readback, expected_after) and readback == expected_settings)
        if attempt == 1:
            # The real service only persists credentials via this endpoint.
            updated = call(prefix, 'persist_via_password_api', port, '/api/v1/auth/password', 200,
                           method='PUT', body={'currentPassword': password, 'newPassword': password},
                           token=token, host=PUBLIC_HOST)
            require(prefix + '.persist_returns_session', isinstance(updated, dict) and isinstance(updated.get('token'), str))
            credential = state / '.rbittorrent' / 'auth.json'
            require(prefix + '.credential_is_private_file', credential.is_file() and not credential.is_symlink()
                    and stat.S_IMODE(credential.stat().st_mode) == 0o600)
        require(prefix + '.child_alive_before_stop', process.poll() is None)
        stop_child(process, checks, prefix + '.sigint_exit_zero')
    require('candidate_bytes_unchanged', hashlib.sha256(binary.read_bytes()).hexdigest() == checks.pop('_candidate_sha256'))


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    checks = {}
    children = []
    candidate_sha = None
    ok = False
    failure = None
    previous_handlers = {}
    try:
        if len(argv) != 1:
            raise SmokeFailure('candidate_path_argument_required')
        binary = Path(argv[0]).resolve(strict=True)
        if not binary.is_file() or not os.access(binary, os.X_OK):
            raise SmokeFailure('candidate_not_executable')
        candidate_sha = hashlib.sha256(binary.read_bytes()).hexdigest()
        checks['_candidate_sha256'] = candidate_sha
        def interrupted(_signum, _frame):
            raise SmokeFailure('parent_interrupted')
        for sig in [signal.SIGINT, signal.SIGTERM]:
            previous_handlers[sig] = signal.signal(sig, interrupted)
        # Explicit /tmp ignores any inherited production TMPDIR configuration.
        with tempfile.TemporaryDirectory(prefix='rb-candidate-smoke-', dir=Path(__file__).resolve().parent) as folder:
            root = Path(folder)
            try:
                smoke(binary, root, checks, children)
                ok = True
            finally:
                # Prevent repeated user/parent signals from interrupting own cleanup.
                for sig in previous_handlers:
                    signal.signal(sig, signal.SIG_IGN)
                checks['owned_children_reaped'] = reap_owned_children(children)
                ok = ok and checks['owned_children_reaped']
    except BaseException as error:
        # Never stringify unknown exceptions: they may include request bodies/tokens.
        failure = str(error) if isinstance(error, SmokeFailure) else 'internal_' + type(error).__name__
        ok = False
    finally:
        checks.pop('_candidate_sha256', None)
        if children and any(child.poll() is None for child in children):
            checks['owned_children_reaped'] = reap_owned_children(children)
        for sig, old in previous_handlers.items():
            signal.signal(sig, old)
    result = {'ok': ok, 'candidate_sha256': candidate_sha, 'checks': checks}
    if failure is not None:
        result['failed_check'] = failure
    print(json.dumps(result, sort_keys=True))
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main())
