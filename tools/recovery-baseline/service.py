#!/usr/bin/env python3
"""Bounded Linux service restart probes in a private loopback-only network namespace.

Run this entire Python process inside a new network namespace with lo up. Each
case owns a fresh fixture and two service processes; no production paths/ports
are accepted. Cold start means a new service process, not cold disk/cache.
"""
import argparse
import fcntl
import stat
import http.client
import importlib.util
import json
import os
from pathlib import Path
import platform
import re
import secrets
import shutil
import signal
import socket
import subprocess
import threading
import time


def load_tool(name):
    spec = importlib.util.spec_from_file_location('service_probe_' + name, Path(__file__).with_name(name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


runner = load_tool('run')
cancellation = load_tool('cancel')
REDACTED = '[REDACTED]'


def require(condition, message):
    if not condition:
        raise ValueError(message)


def create_output(directory):
    directory.mkdir(parents=True, mode=0o700, exist_ok=False)


def validate_namespace(current, host, interfaces, routed_interfaces, loopback_up):
    require(current != host, 'service probe requires a different network namespace from its host parent')
    require(set(interfaces) == {'lo'}, 'isolated network namespace must contain only lo')
    require(not set(routed_interfaces) - {'lo'}, 'network namespace contains an external route')
    require(loopback_up, 'isolated namespace loopback interface must be up')


def namespace_proof(host_fd):
    require(type(host_fd) is int and host_fd >= 3, 'inherited host network namespace FD is required')
    current = os.readlink('/proc/self/ns/net')
    inherited = os.readlink('/proc/self/fd/{}'.format(host_fd))
    match = re.fullmatch(r'net:\[([0-9]+)\]', inherited)
    info = os.fstat(host_fd)
    require(match is not None and stat.S_ISREG(info.st_mode), 'inherited FD is not a namespace file')
    require(info.st_ino == int(match.group(1)), 'namespace FD stat/link identity mismatch')
    # Linux nsfs NS_GET_NSTYPE, returning the CLONE_NEWNET namespace type.
    namespace_type = fcntl.ioctl(host_fd, 0xb703)
    require(namespace_type == 0x40000000, 'inherited FD does not identify a network namespace')
    require(current != inherited, 'current namespace matches inherited host namespace')
    init = None; init_error = None
    try:
        init = os.readlink('/proc/1/ns/net')
    except PermissionError:
        # A rootless user namespace cannot necessarily inspect host PID 1. The
        # independently inherited and typed host namespace FD remains mandatory.
        init_error = 'PermissionError'
    if init is not None:
        require(current != init, 'current namespace also matches PID 1')
    return dict(self_netns=current, host_netns=inherited, host_netns_fd=host_fd,
                host_netns_device=info.st_dev, host_netns_inode=info.st_ino,
                host_netns_type=namespace_type, init_netns=init, init_netns_error=init_error)


def namespace_preflight(host_fd):
    require(platform.system() == 'Linux', 'real service probe requires Linux /proc FD evidence')
    proof = namespace_proof(host_fd)
    interfaces = sorted(name.strip().split(':', 1)[0] for name in Path('/proc/net/dev').read_text().splitlines()[2:])
    routes = Path('/proc/net/route').read_text()
    routed = [line.split()[0] for line in routes.splitlines()[1:] if line.strip()]
    # SIOCGIFFLAGS reads this process's namespace, unlike a host-mounted sysfs.
    import fcntl
    import struct
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        flags = struct.unpack_from('H', fcntl.ioctl(sock, 0x8913, struct.pack('256s', b'lo')), 16)[0]
    validate_namespace(proof['self_netns'], proof['host_netns'], interfaces, routed, bool(flags & 1))
    with socket.socket() as sock:
        sock.settimeout(.2)
        require(sock.connect_ex(('127.0.0.1', 9)) != 0, 'fixture tracker port 9 is unexpectedly occupied')
    return dict(proof, interfaces=interfaces,
                route_raw=routes, ipv6_route_raw=Path('/proc/net/ipv6_route').read_text(),
                loopback_up=True, isolated=True,
                boundary='private namespace contains only lo; service, HTTP probe, peer ports and tracker share this namespace')


def bdecode(data):
    def parse(pos, depth):
        require(depth < 64 and pos < len(data), 'invalid fixture bencode')
        if data[pos:pos + 1] == b'i':
            end = data.index(b'e', pos + 1)
            return int(data[pos + 1:end]), end + 1
        if data[pos:pos + 1] in (b'l', b'd'):
            mapping = data[pos:pos + 1] == b'd'; value = {} if mapping else []; pos += 1
            while pos < len(data) and data[pos:pos + 1] != b'e':
                item, pos = parse(pos, depth + 1)
                if mapping:
                    require(isinstance(item, bytes) and item not in value, 'invalid fixture dictionary key')
                    value[item], pos = parse(pos, depth + 1)
                else:
                    value.append(item)
            require(pos < len(data), 'unterminated fixture bencode')
            return value, pos + 1
        end = data.index(b':', pos)
        length = int(data[pos:end]); start = end + 1
        require(length >= 0 and start + length <= len(data), 'invalid fixture byte length')
        return data[start:start + length], start + length
    value, end = parse(0, 0)
    require(end == len(data), 'trailing fixture bencode')
    return value


def validate_metainfo(data):
    top = bdecode(data)
    require(isinstance(top, dict) and isinstance(top.get(b'info'), dict), 'fixture metainfo missing info')
    require(top[b'info'].get(b'private') == 1, 'fixture must be private')
    require(top.get(b'announce') == b'http://127.0.0.1:9/unused', 'fixture tracker differs from closed loopback endpoint')
    require(not any(key in top for key in (b'announce-list', b'nodes', b'url-list', b'httpseeds')),
            'fixture cannot include additional trackers, nodes or HTTP seeds')


def validate_progress(row, fixture, manifest):
    lengths = manifest['piece_lengths']; bits = fixture['expected_valid']
    require(len(lengths) == len(bits), 'fixture length/bitmap mismatch')
    expected = dict(id=fixture['identity'], totalBytes=fixture['bytes'],
                    downloadedBytes=fixture['payload_bytes'], uploadedBytes=17,
                    leftBytes=sum(length for length, valid in zip(lengths, bits) if not valid),
                    verifiedPieces=sum(bits), selectedPieces=len(bits), connectedPeers=0,
                    downloadBytesPerSecond=0, uploadBytesPerSecond=0)
    for name, value in expected.items():
        require(type(row.get(name)) is type(value) and row[name] == value, 'API progress mismatch: ' + name)
    require(row.get('status') in ('running', 'completed', 'failed', 'stopped'), 'unexpected task status')


def validate_startup(row, tasks):
    expected = dict(phase='ready', total=tasks, completed=tasks, failed=0, currentTaskId=None, queuedTaskIds=[])
    for name, value in expected.items():
        require(type(row.get(name)) is type(value) and row[name] == value, 'startup completion mismatch: ' + name)


class HttpTrace:
    """Retain decoded raw HTTP bodies/headers; replace credential bytes before disk."""
    def __init__(self, path, host, port, password):
        self.path, self.host, self.port = path, host, port
        self.password, self.token = password, None
        self.secrets = [password]
        self.latencies = []

    def redact(self, text):
        for value in self.secrets:
            text = text.replace(value, REDACTED)
        return text

    def request(self, path, method='GET', body=None, authenticated=True):
        require(path.startswith('/api/v1/') and '\r' not in path and '\n' not in path, 'invalid API path')
        encoded = json.dumps(body).encode() if body is not None else None
        headers = {'Content-Type': 'application/json', 'Connection': 'close',
                   'Host': '{}:{}'.format(self.host, self.port), 'Accept-Encoding': 'identity'}
        if encoded is not None:
            headers['Content-Length'] = str(len(encoded))
        if authenticated and self.token:
            headers['Authorization'] = 'Bearer ' + self.token
        started = time.monotonic_ns()
        row = dict(sequence=len(self.latencies), started_monotonic_ns=started,
                   request=dict(method=method, path=path, headers=headers,
                                body_utf8=encoded.decode() if encoded is not None else ''), response=None)
        connection = http.client.HTTPConnection(self.host, self.port, timeout=1)
        try:
            connection.request(method, path, body=encoded, headers=headers)
            response = connection.getresponse()
            row['response'] = dict(status=response.status, headers=response.getheaders(), body_utf8='')
            raw = response.read(1024 * 1024 + 1)
            require(len(raw) <= 1024 * 1024, 'API response exceeded probe bound')
            row['response']['body_utf8'] = raw.decode('utf-8')
            value = runner.strict_json(raw.decode()) if raw else None
            if path == '/api/v1/auth/login' and response.status == 200:
                require(isinstance(value, dict) and isinstance(value.get('token'), str) and value['token'], 'login omitted token')
                self.token = value['token']; self.secrets.append(self.token)
            return response.status, value
        except Exception as error:
            row['transport_error'] = type(error).__name__
            raise
        finally:
            connection.close()
            row['elapsed_ns'] = time.monotonic_ns() - started
            self.latencies.append(row['elapsed_ns'])
            for key in list(headers):
                if key.lower() in ('authorization', 'cookie'):
                    headers[key] = REDACTED
            if row['response']:
                row['response']['headers'] = [(k, REDACTED if k.lower() in ('set-cookie', 'authorization') else v)
                                               for k, v in row['response']['headers']]
            for part in ('request', 'response'):
                if row[part]:
                    row[part]['body_utf8'] = re.sub(r'("(?:password|token)"\s*:\s*)"(?:\\.|[^"\\])*"',
                        lambda match: match.group(1) + '"' + REDACTED + '"', row[part]['body_utf8'])
            with self.path.open('a') as stream:
                stream.write(self.redact(json.dumps(row)) + '\n')

    def json(self, path, method='GET', body=None, expected=200, authenticated=True):
        status, value = self.request(path, method, body, authenticated)
        require(status == expected, 'unexpected HTTP status {} for {}'.format(status, path))
        return value

    def summary(self):
        values = sorted(self.latencies)
        return dict(requests=len(values), timeout_seconds=1,
                    max_ns=max(values) if values else None,
                    p50_ns=values[len(values) // 2] if values else None,
                    p95_ns=values[min(len(values)-1, int(len(values)*.95))] if values else None,
                    scope='HTTP response through body decode, includes polling/login and scheduler; no speed claim')


class FdSampler:
    def __init__(self, pid, directory):
        self.pid, self.directory = pid, directory
        self.stop = threading.Event(); self.peak = 0; self.samples = 0
        self.error = None; self.disappearance = None; self.termination = None
        self.started_ns = time.monotonic_ns(); self.ended_ns = None
        self.stop_requested_ns = None; self.joined_ns = None; self.join_complete = False
        self.thread = threading.Thread(target=self.collect, daemon=True)
        self.thread.start()

    @staticmethod
    def exception_receipt(error):
        return dict(type=type(error).__name__, errno=getattr(error, 'errno', None),
                    message=str(error), observed_monotonic_ns=time.monotonic_ns())

    def collect(self):
        try:
            with (self.directory / 'fd.jsonl').open('w') as stream:
                while not self.stop.is_set():
                    try:
                        count = len(list(Path('/proc/{}/fd'.format(self.pid)).iterdir()))
                    except (FileNotFoundError, ProcessLookupError) as error:
                        self.disappearance = self.exception_receipt(error)
                        self.termination = 'process_disappeared'
                        break
                    self.peak = max(self.peak, count); self.samples += 1
                    stream.write(json.dumps(dict(monotonic_ns=time.monotonic_ns(), pid=self.pid, fd_count=count)) + '\n')
                    stream.flush()
                    self.stop.wait(.02)
                if self.termination is None:
                    self.termination = 'stop_requested'
        except Exception as error:
            self.error = self.exception_receipt(error)
            self.termination = 'sampling_error'
        finally:
            self.ended_ns = time.monotonic_ns()
            try:
                runner.append_json(self.directory / 'fd-sampler.jsonl',
                    dict(event='sampler_ended', pid=self.pid, monotonic_ns=self.ended_ns,
                         termination=self.termination, error=self.error, disappearance=self.disappearance,
                         samples=self.samples, sampled_peak=self.peak))
            except Exception as error:
                # A failed thread receipt must invalidate the owner's result.
                # Keep any earlier sampling failure rather than replacing it.
                receipt_error = self.exception_receipt(error)
                receipt_error['stage'] = 'sampler_ended_receipt'
                if self.error is not None:
                    receipt_error['sampling_error'] = self.error
                self.error = receipt_error
                self.termination = 'sampling_error'

    def stop_sampling(self):
        self.stop_requested_ns = time.monotonic_ns()
        self.stop.set(); self.thread.join(timeout=2)
        self.join_complete = not self.thread.is_alive()
        self.joined_ns = time.monotonic_ns()
        receipt = dict(event='stop_and_join', pid=self.pid, stop_requested_monotonic_ns=self.stop_requested_ns,
                       joined_monotonic_ns=self.joined_ns, join_complete=self.join_complete,
                       error=self.error, disappearance=self.disappearance)
        runner.append_json(self.directory / 'fd-sampler.jsonl', receipt)
        return receipt

    def finish(self):
        # Caller has already stopped sampling, then signalled and reaped the
        # process. A strict stat distinguishes disappearance from permission loss.
        release_error = None
        try:
            os.stat('/proc/{}/fd'.format(self.pid))
            released = False
        except (FileNotFoundError, ProcessLookupError):
            released = True
        except OSError as error:
            released = False; release_error = self.exception_receipt(error)
        result = dict(sampled_peak=self.peak, samples=self.samples, interval_ms=20,
                      process_fd_directory_absent_after_reap=released,
                      sampling_started_monotonic_ns=self.started_ns,
                      sampling_ended_monotonic_ns=self.ended_ns,
                      stop_requested_monotonic_ns=self.stop_requested_ns,
                      joined_monotonic_ns=self.joined_ns, join_complete=self.join_complete,
                      termination=self.termination, error=self.error, disappearance=self.disappearance,
                      release_check_error=release_error, release_checked_monotonic_ns=time.monotonic_ns(),
                      scope='FD samples cover startup/recovery/HTTP; stop and join precede SIGTERM. Post-reap FD disappearance is checked separately; shutdown FD peaks are not sampled.')
        result['valid'] = self.join_complete and self.error is None and self.samples > 0 and released
        runner.append_json(self.directory / 'fd-sampler.jsonl', dict(event='post_reap_check', **result))
        return result


def checkpoint_snapshot(download, identity):
    state = download / '.rbittorrent'
    path = state / 'task-stop-reasons.json'
    reasons = runner.strict_json(path.read_text()) if path.exists() else {}
    require(reasons in ({}, {identity: 'service_shutdown'}), 'unexpected durable stop reason or task')
    paths = sorted(p for p in download.rglob('*') if p.is_file() and
                   (p.name == 'files.json' or p.suffix == '.rbittorrent' or p.name.endswith('.v2.json')))
    require(paths, 'no checkpoint files')
    return dict(sha256={str(p.relative_to(download)): cancellation.sha(p) for p in paths},
                states={str(p.relative_to(download)): runner.strict_json(p.read_text()) for p in paths},
                stop_reasons=reasons)


def parse_service_event(log, fixture, outer_ns, generation=1):
    lines = [re.sub(r'\x1b\[[0-9;]*m', '', line) for line in log.splitlines()
             if 'rbittorrent::recovery_timing:' in line]
    converted = []
    for line in lines:
        pairs = re.findall(r'(\w+)=([^\s]+)', line.split('rbittorrent::recovery_timing:', 1)[1])
        require(len(dict(pairs)) == len(pairs), 'duplicate recovery event fields')
        fields = {'message': 'recovery timing'}
        for name, value in pairs:
            fields[name] = int(value) if re.fullmatch(r'[0-9]+', value) else json.loads(value) if value.startswith('"') else value
        converted.append(json.dumps(dict(target=runner.TARGET, level='DEBUG', fields=fields)))
    context = dict(fixture); context['elapsed_ns'] = outer_ns
    if generation == 2 and fixture['kind'] != 'v2':
        # v1 rechecks surviving claims; v2 always scans its entire piece inventory.
        context['pieces'] = sum(fixture['expected_valid'])
        context['expected_valid'] = [True] * context['pieces']
    return runner.recovery_event('\n'.join(converted), context, True)


def wait_for(operation, proc, seconds):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        require(proc.poll() is None, 'owned service exited before probe completed')
        try:
            value = operation()
            if value:
                return value
        except (OSError, http.client.HTTPException):
            pass
        time.sleep(.02)
    raise TimeoutError('service condition exceeded bounded probe deadline')


def stop_process(proc):
    forced = False
    if proc.poll() is None:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            cancellation.wait_for_exit(proc, 15)
        except subprocess.TimeoutExpired:
            forced = True
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait(timeout=5)
    return dict(returncode=proc.returncode, forced_kill=forced, reaped=proc.poll() is not None)


def fixture_stage(binary, arguments, directory, command, case, root, previous=None):
    runner.successful(runner.run_child([str(binary), command, '--root', str(root), *arguments], directory, 180))
    return runner.load_result(directory / 'stdout.jsonl', command, case, root, previous)


def launch(binary, directory, fixture, manifest, download, password, generation, timeout):
    directory.mkdir()
    with socket.socket() as reservation:
        reservation.bind(('127.0.0.1', 0)); port = reservation.getsockname()[1]
    argv = [str(binary), '--listen', '127.0.0.1:{}'.format(port), '--download-directory', str(download),
            '--dht-listen', '127.0.0.1:0', '--dht-bootstrap', '127.0.0.1:9']
    env = dict(RUST_LOG='warn,rbittorrent::recovery_timing=debug', NO_COLOR='1', RBITTORRENT_SERVICE_PASSWORD=password)
    runner.write_json(directory / 'command.json', dict(argv=argv, environment={k: REDACTED if k == 'RBITTORRENT_SERVICE_PASSWORD' else v for k, v in env.items()}))
    trace = HttpTrace(directory / 'http.jsonl', '127.0.0.1', port, password)
    started = time.monotonic_ns(); result = dict(generation=generation)
    with (directory / 'stdout.log').open('wb') as out, (directory / 'stderr.log').open('wb') as err:
        proc = None; sampler = None
        try:
            proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=out, stderr=err,
                                    env=env, start_new_session=True, close_fds=True, cwd=str(directory))
            sampler = FdSampler(proc.pid, directory)
            wait_for(lambda: trace.request('/api/v1/health', authenticated=False)[0] == 200, proc, timeout)
            trace.json('/api/v1/torrents', expected=401, authenticated=False)
            trace.json('/api/v1/auth/login', 'POST', {'password': password}, authenticated=False)
            def ready():
                row = trace.json('/api/v1/startup')
                return row if row['phase'] == 'ready' else None
            startup = wait_for(ready, proc, timeout)
            validate_startup(startup, 1)
            result['startup'] = startup; result['start_to_ready_ns'] = time.monotonic_ns() - started
            rows = trace.json('/api/v1/torrents')
            require(len(rows) == 1, 'service inventory must contain exactly its one fixture')
            validate_progress(rows[0], fixture, manifest)
            detail = trace.json('/api/v1/torrents/' + fixture['identity'])
            validate_progress(detail, fixture, manifest)
            require(detail.get('private') is True and detail.get('peers') == [], 'fixture private/peer boundary differs')
            traffic = trace.json('/api/v1/traffic')
            require(traffic == dict(downloadedBytes=0, uploadedBytes=0), 'unexpected network payload traffic')
            result.update(recovered_summary=rows[0], recovered_detail=detail, traffic=traffic)
        except Exception as error:
            result['failure'] = type(error).__name__ + ': ' + str(error)
            raise
        finally:
            try:
                try:
                    if sampler is not None:
                        result['fd_sampling_stop'] = sampler.stop_sampling()
                finally:
                    if proc is not None:
                        result['shutdown_requested_monotonic_ns'] = time.monotonic_ns()
                        result['process'] = stop_process(proc)
                        result['process']['pid'] = proc.pid
            finally:
                try:
                    if sampler is not None:
                        result['fd'] = sampler.finish()
                finally:
                    result['http'] = trace.summary()
                    out.flush(); err.flush()
                    # Also redact on an unsuccessful probe, after child cleanup.
                    for name in ('stdout.log', 'stderr.log'):
                        path = directory / name
                        path.write_text(trace.redact(path.read_text()))
                    runner.write_json(directory / 'result.json', result)
    require(result['process']['returncode'] == 0 and not result['process']['forced_kill'], 'service did not exit cleanly')
    require(result['fd']['valid'], 'FD sampler/release verification failed; inspect result.json and fd-sampler.jsonl')
    require(result['fd']['joined_monotonic_ns'] <= result['shutdown_requested_monotonic_ns'],
            'FD sampling did not finish before service shutdown')
    result['event'] = parse_service_event((directory / 'stderr.log').read_text(), fixture,
                                           result['start_to_ready_ns'], generation)
    result['checkpoint'] = checkpoint_snapshot(download, fixture['identity'])
    runner.write_json(directory / 'result.json', result)
    return result


def sample(binary, fixture_binary, directory, case, timeout):
    directory.mkdir()
    root = directory / 'fixture'
    arguments = ['--kind', case['kind'], '--layout', case['layout'], '--condition', case['condition'],
                 '--mib', str(case['mib']), '--piece-kib', str(case['piece_kib'])]
    fixture = fixture_stage(fixture_binary, arguments, directory / 'prepare', 'prepare', case, root)
    manifest = runner.strict_json((root / 'fixture.json').read_text())
    validate_metainfo((root / 'source.torrent').read_bytes())
    download = root / 'download'; state = download / '.rbittorrent'
    identity = fixture['identity']
    if case['kind'] == 'v2':
        uploads = state / 'uploads'; uploads.mkdir()
        shutil.copyfile(root / 'source.torrent', uploads / (identity + '.torrent'))
        runner.write_json(state / 'managed-sources.json', {identity: 'uploads/' + identity + '.torrent'})
    runner.write_json(state / 'task-stop-reasons.json', {identity: 'service_shutdown'})
    runner.write_json(state / 'public-trackers.json', dict(trackers=[], max_working_trackers=20, auto_resume_interrupted=True))
    password = secrets.token_urlsafe(32)
    results = []
    for generation in (1, 2):
        row = launch(binary, directory / ('launch-' + str(generation)), fixture, manifest,
                     download, password, generation, timeout)
        verify = fixture_stage(fixture_binary, [], directory / ('verify-' + str(generation)), 'verify', case, root, fixture)
        row['independent_verification'] = verify['verification_passed']
        row['verified_checkpoint_bits'] = verify['checkpoint_valid']
        results.append(row)
        runner.write_json(directory / 'result.json', dict(case=case, identity=identity, generations=results, complete=False))
    require(results[0]['verified_checkpoint_bits'] == results[1]['verified_checkpoint_bits'],
            'second recovery changed the independently verified checkpoint bitmap')
    result = dict(case=case, identity=identity, generations=results, complete=True,
                  restart_verified_bitmap_unchanged=True,
                  scope='two cold service processes complete recovery; SIGTERM drains each; second v1 scan rechecks surviving claims while v2 scans every piece')
    runner.write_json(directory / 'result.json', result)
    return result


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host-netns-fd', type=int, required=True, help='host parent opens /proc/self/ns/net and passes this FD through unshare; closed before fixture/service launch')
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--fixture-binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--kinds', nargs='+', choices=['v1', 'hybrid', 'v2'], default=['v1', 'hybrid', 'v2'])
    parser.add_argument('--conditions', nargs='+', choices=['complete', 'corrupt', 'missing'], default=['complete', 'corrupt', 'missing'])
    parser.add_argument('--layouts', nargs='+', choices=['single', 'multi'], default=['single'])
    parser.add_argument('--mib', type=int, default=64)
    parser.add_argument('--piece-kib', type=int, default=16)
    parser.add_argument('--timeout', type=int, default=60)
    args = parser.parse_args(argv)
    if not 1 <= args.mib <= 256 or not 1 <= args.timeout <= 300:
        parser.error('mib must be 1..256 and timeout 1..300 seconds')
    if not 16 <= args.piece_kib <= 4096 or args.piece_kib & (args.piece_kib - 1):
        parser.error('piece-kib must be a power of two in 16..4096')
    return args


def main(argv=None):
    args = parse_args(argv)
    args.binary = args.binary.resolve(strict=True); args.fixture_binary = args.fixture_binary.resolve(strict=True)
    args.output = args.output.resolve()
    try:
        isolation = namespace_preflight(args.host_netns_fd)
    finally:
        if args.host_netns_fd >= 3:
            os.close(args.host_netns_fd)
    isolation['host_netns_fd_closed_before_children'] = True
    create_output(args.output)
    metadata = dict(schema_version=1, service_sha256=cancellation.sha(args.binary),
                    fixture_binary_sha256=cancellation.sha(args.fixture_binary),
                    tool_sha256={name: cancellation.sha(Path(__file__).with_name(name))
                                 for name in ('service.py', 'run.py', 'cancel.py')},
                    python=platform.python_version(), platform=platform.platform(), isolation=isolation,
                    results=[], complete=False,
                    limits=['Cold service process, not cold cache/disk.',
                            'API exposes aggregate verified progress, not a per-piece bitmap; bitmap and payload are independently verified from checkpoint.',
                            'FD peak is sampled every 20ms during startup/recovery/HTTP, stopped and joined before SIGTERM; no shutdown high-water mark. Post-reap FD release is checked separately.',
                            'Both startups complete recovery; second v1/hybrid scans surviving claims, while v2 scans all pieces again.',
                            'Raw HTTP means decoded request/response headers and body, with credentials replaced before writing; not packet capture.'])
    try:
        for kind in args.kinds:
            for layout in args.layouts:
                for condition in args.conditions:
                    case = dict(kind=kind, layout=layout, condition=condition, mib=args.mib, piece_kib=args.piece_kib)
                    metadata['results'].append(sample(args.binary, args.fixture_binary,
                        args.output / '{}-{}-{}'.format(kind, layout, condition), case, args.timeout))
                    runner.write_json(args.output / 'summary.json', metadata)
        require(cancellation.sha(args.binary) == metadata['service_sha256'] and
                cancellation.sha(args.fixture_binary) == metadata['fixture_binary_sha256'],
                'executed binary changed during probe')
        metadata['complete'] = True
    except Exception as error:
        metadata['failure'] = type(error).__name__ + ': ' + str(error)
        raise
    finally:
        runner.write_json(args.output / 'summary.json', metadata)
    print(json.dumps(dict(cases=len(metadata['results']), process_launches=2*len(metadata['results']), verified=True)))


if __name__ == '__main__':
    signal.signal(signal.SIGINT, signal.default_int_handler)
    main()
