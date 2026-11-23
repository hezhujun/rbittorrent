#!/usr/bin/env python3
"""Run locally ON the target host after independent review; never builds or SSHs.

mode candidate newsha expected_old [--web-candidate SAME_FILESYSTEM_DIRECTORY]
Current release: v0.4.5. Startup API readiness is verified after replacement.
Without usable credentials, only a provably empty persisted recovery plan is accepted.
Backups contain secrets and remain 0700. JSON output contains hashes/counts only.
A failed deployment restores artifacts, never overlays old task state.
"""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import sqlite3
import stat
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


class GateFailure(Exception):
    pass


def require(value):
    if not value:
        raise GateFailure()


def sha(path):
    h = hashlib.sha256()
    with open(path, 'rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def regular(path):
    require(stat.S_ISREG(Path(path).lstat().st_mode))
    return Path(path)


def optional_hash(path):
    path = Path(path)
    if not path.exists() and not path.is_symlink():
        return None
    return sha(regular(path))


def read_json(path, default=None):
    path = Path(path)
    if not path.exists():
        return {} if default is None else default
    regular(path)
    with path.open() as stream:
        return json.load(stream)


def save_json(path, value):
    with open(path, 'x', encoding='utf8') as stream:
        json.dump(value, stream, indent=2, sort_keys=True)
        stream.write('\n')
        stream.flush()
        os.fsync(stream.fileno())


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def replace_binary(source, target, expected, owner):
    fd, name = tempfile.mkstemp(prefix='.pipeline-stage-', dir=target.parent)
    try:
        with os.fdopen(fd, 'wb') as output, open(regular(source), 'rb') as stream:
            shutil.copyfileobj(stream, output)
            os.fchmod(output.fileno(), stat.S_IMODE(owner.st_mode))
            actual = os.fstat(output.fileno())
            if (actual.st_uid, actual.st_gid) != (owner.st_uid, owner.st_gid):
                os.fchown(output.fileno(), owner.st_uid, owner.st_gid)
            output.flush()
            os.fsync(output.fileno())
        require(sha(name) == expected)
        os.replace(name, target)
        sync_directory(target.parent)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def task_state(data):
    files = read_json(data / 'files.json')
    pending = read_json(data / 'pending-tasks.json')
    managed = read_json(data / 'managed-sources.json')
    reasons = read_json(data / 'task-stop-reasons.json')
    require(all(isinstance(x, dict) for x in [files, pending, managed, reasons]))
    v2 = {}
    sources = {}
    for identity, relative in managed.items():
        require(isinstance(identity, str) and Path(identity).name == identity and identity not in ['.', '..'])
        require(isinstance(relative, str))
        rel = Path(relative)
        require(not rel.is_absolute() and len(rel.parts) == 2 and rel.parts[0] == 'uploads'
                and rel.suffix == '.torrent' and '..' not in rel.parts)
        source = data / rel
        if source.exists():
            sources[identity] = sha(regular(source))
        resume = data / (identity + '.v2.json')
        if identity not in files and resume.exists() and source.exists():
            require(re.fullmatch('[0-9a-fA-F]{64}', identity) is not None)
            item = read_json(resume)
            require(bytes(item['info_hash']).hex() == identity.lower())
            v2[identity] = item
    return dict(ids=sorted(set(files) | set(pending) | set(v2)), files=files,
                pending=pending, managed=managed, source_hashes=sources, v2=v2,
                manual={k: v for k, v in reasons.items() if v == 'user_stopped'})


def progress_preserved(before, after):
    for family in ['files', 'v2']:
        for identity, old in before[family].items():
            require(identity in after[family])
            new = after[family][identity]
            for key in ['finished_pieces', 'verified_pieces']:
                a, b = old[key], new[key]
                require(isinstance(a, list) and isinstance(b, list) and len(a) == len(b))
                require(all(type(x) is bool for x in a + b))
                require(all(not value or b[i] for i, value in enumerate(a)))
            require(old.get('selected_pieces', []) == new.get('selected_pieces', []))
            require(old['total_size'] == new['total_size'])
            require(old['downloaded'] <= new['downloaded'])
            require(old['uploaded'] <= new['uploaded'])
            if family == 'files':
                require(old['left'] >= new['left'])
                require(old.get('dir_path') == new.get('dir_path'))
            else:
                require(old['info_hash'] == new['info_hash'])


def inventory_preserved(before, after):
    require(before['ids'] == after['ids'])
    require(before['manual'] == after['manual'])
    # A pending entry may disappear into a checkpoint under the same ID.
    # Existing managed sources must remain identical; same-ID handoffs may add one.
    for key, value in before['managed'].items():
        require(after['managed'].get(key) == value)
    for key, value in before['source_hashes'].items():
        require(after['source_hashes'].get(key) == value)
    for key in set(before['pending']) & set(after['pending']):
        a, b = before['pending'][key], after['pending'][key]
        for field in ['source', 'source_type']:
            require(a.get(field) == b.get(field))
    progress_preserved(before, after)


def empty_recovery_plan(stopped, settings):
    """A sufficient condition, not an emulation of all manager admission rules.

    StartupRecovery::start uses the saved auto_resume_interrupted setting (default
    true). Otherwise user_stopped excludes every matching ID from admission,
    including pending metadata. Do not infer this from only the v1 file manifest.
    """
    enabled = settings.get('auto_resume_interrupted', True)
    require(type(enabled) is bool)
    if not enabled:
        return 'auto_resume_disabled'
    if set(stopped['ids']) <= set(stopped['manual']):
        return 'all_registered_tasks_user_stopped'
    return None


def validate_startup(value):
    require(isinstance(value, dict))
    require(value.get('phase') in ['recovering', 'ready', 'stopping'])
    for name in ['total', 'completed', 'failed']:
        require(type(value.get(name)) is int and value[name] >= 0)
    require(value['failed'] <= value['completed'] <= value['total'])
    require('currentTaskId' in value and 'queuedTaskIds' in value)
    require(value['currentTaskId'] is None or isinstance(value['currentTaskId'], str))
    require(isinstance(value['queuedTaskIds'], list))
    require(all(isinstance(item, str) for item in value['queuedTaskIds']))
    # A plan can reach ready with failures; ready alone is deliberately insufficient.
    require(value['phase'] != 'stopping' and value['failed'] == 0)
    if value['phase'] == 'ready':
        require(value['completed'] == value['total'])
        require(value['currentTaskId'] is None and value['queuedTaskIds'] == [])
        return True
    return False


def ready_inventory(data, baseline=None):
    path = data / 'discovery.sqlite'
    if not path.exists():
        return {}
    regular(path)
    db = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True,
                         timeout=10, isolation_level=None)
    result = dict(baseline or {})
    try:
        # Capture ready identities using the covering index, then release the
        # cursor before bounded primary-key blob reads. Never hold a transaction
        # while hashing blobs, and avoid sorting the large raw-info table.
        cursor = db.execute("SELECT id FROM torrents INDEXED BY discovery_ready_search WHERE status='ready'")
        identities = [row[0] for row in cursor.fetchall()]
        cursor.close()
        require(set(result) <= set(identities))
        identities = [identity for identity in identities if identity not in result]
        for start in range(0, len(identities), 128):
            batch = identities[start:start + 128]
            placeholders = ','.join('?' for _ in batch)
            cursor = db.execute("SELECT id,raw_info FROM torrents INDEXED BY sqlite_autoindex_torrents_1 WHERE status='ready' AND id IN (" + placeholders + ")", batch)
            rows = cursor.fetchall()
            cursor.close()
            require({row[0] for row in rows} == set(batch))
            for identity, raw in rows:
                require(isinstance(raw, bytes))
                result[identity] = hashlib.sha256(raw).hexdigest()
    finally:
        db.close()
    return result


def state_extras(data, stopped, destination):
    """Back up v1 sidecars/blobs outside .rbittorrent, never payload files."""
    seen = set()
    index = []
    for item in stopped['files'].values():
        if item.get('checkpoint_version') == 2:
            blob = item['metainfo_blob']
            require(re.fullmatch('[0-9a-f]{64}', blob) is not None)
            meta = read_json(data / '.checkpoint-meta' / (blob + '.json'))
        else:
            meta = item['metainfo']
        name = meta['info']['name']
        require(isinstance(name, str) and Path(name).name == name and name not in ['.', '..'])
        directory = Path(item['dir_path']) if item.get('dir_path') else data.parent
        sidecar = directory / (name + '.rbittorrent')
        for source in [sidecar, directory / '.checkpoint-meta']:
            if not source.exists() or source in seen:
                continue
            seen.add(source)
            target = destination / str(len(index))
            if source.is_dir():
                require(not source.is_symlink())
                shutil.copytree(source, target, symlinks=True)
            else:
                shutil.copy2(regular(source), target)
            index.append({'source': str(source), 'backup': target.name})
    save_json(destination / 'index.json', index)


class Deployment:
    def __init__(self, args):
        self.args = args
        self.oracle = args.mode == 'oracle'
        self.install = Path('/opt/rbittorrent/rbittorrent-service' if self.oracle else '/home/user/.local/opt/rbittorrent/rbittorrent-service')
        self.data = Path('/home/ubuntu/rbittorrent/.rbittorrent' if self.oracle else '/data/repository/user/Videos/_videos/rbittorrent/.rbittorrent')
        self.ctl = ['systemctl'] + ([] if self.oracle else ['--user'])
        self.unit = 'rbittorrent.service'
        self.web_unit = 'rbittorrent-web.service'
        self.backend_store = Path('/home/user/.config/rbittorrent/web-backends.json')
        self.phase = 'preflight'
        self.record = {'schema': 1, 'mode': args.mode, 'new_sha256': args.newsha,
                       'expected_old_sha256': args.expected_old,
                       'started_at': datetime.datetime.now(datetime.timezone.utc).isoformat()}
        self.backup = None
        self.stop_attempted = False
        self.installed = False
        self.web_stopped = False
        self.web_moved = False
        self.web_installed = False
        self.web_active = False
        self.initial_active = False
        self.web = None
        self.http = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def command(self, command, timeout=15):
        return subprocess.run(command, check=True, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, timeout=timeout).stdout.decode().strip()

    def show(self, key, unit=None):
        return self.command(self.ctl + ['show', unit or self.unit, '-p', key, '--value'])

    def control(self, action, unit=None):
        self.command(self.ctl + [action, unit or self.unit], timeout=110)

    def clean_stop(self, unit=None):
        old_pid = self.show('MainPID', unit)
        known_stuck = None
        if self.oracle and self.phase == 'stop' and unit is None:
            inventory = self.authenticated_inventory()
            require(inventory is not None)
            known_stuck = sorted(k for k, v in inventory.items() if v == 'stopping')
            require(known_stuck in [[], ['45c46812029fc043e269b2f050e5031778d07ed7']])
            self.record['pre_stop_stuck_ids'] = known_stuck
            known_stuck = known_stuck or None
        try:
            self.control('stop', unit)
        except subprocess.CalledProcessError:
            require(known_stuck is not None and self.show('MainPID', unit) == '0'
                    and self.show('Result', unit) == 'timeout')
        require(self.show('MainPID', unit) == '0')
        result = self.show('Result', unit)
        state = self.show('ActiveState', unit)
        if result == 'timeout':
            # Only the already diagnosed old process may need systemd's existing
            # 90-second stop timeout. Never hide this as a graceful stop, and
            # never extend the exception to a failed candidate or rollback.
            require(known_stuck is not None and old_pid == str(self.record['old_pid']))
            require(state in ['inactive', 'failed'])
            self.record['old_stop_used_systemd_timeout'] = True
        else:
            require(result == 'success' and state == 'inactive')
            self.record['old_stop_used_systemd_timeout'] = False
        if known_stuck is not None:
            stopped = task_state(self.data)
            reasons = read_json(self.data / 'task-stop-reasons.json')
            require(stopped['manual'] == {known_stuck[0]: 'user_stopped'})
            if result == 'timeout':
                # Old runtime persists service reasons only after joining every
                # worker. A killed join may leave the original absent reasons;
                # absence resumes on cold start, while user intent stays exact.
                require(all(reasons.get(k) in [None, 'service_shutdown']
                            for k in stopped['ids'] if k not in known_stuck))
                self.record['shutdown_intents_persisted'] = False
                self.record['crash_recovery_required'] = True
            else:
                require(all(reasons.get(k) == 'service_shutdown'
                            for k in stopped['ids'] if k not in known_stuck))
                self.record['shutdown_intents_persisted'] = True

    def request(self, path, port=3000, parse=True, timeout=3):
        with self.http.open(f'http://127.0.0.1:{port}' + path, timeout=timeout) as response:
            require(response.status == 200)
            body = response.read()
        return json.loads(body) if parse else body

    def auth_health(self, port=3000, deadline=None):
        def get(path):
            timeout = 3 if deadline is None else min(3, deadline - time.monotonic())
            require(timeout > 0)
            return self.request(path, port, timeout=timeout)
        require(get('/api/v1/health')['status'] == 'ok')
        require(get('/api/v1/auth/status')['enabled'] is True)
        try:
            get('/api/v1/torrents')
        except urllib.error.HTTPError as error:
            require(error.code == 401)
        else:
            raise GateFailure()

    def await_health(self, port=3000):
        # The old count of retries did not bound time spent in HTTP timeouts.
        deadline = time.monotonic() + (900 if port == 3000 else 40)
        while time.monotonic() < deadline:
            try:
                self.auth_health(port, deadline=deadline)
                return
            except (OSError, ValueError, GateFailure):
                remaining = deadline - time.monotonic()
                if remaining > 0:
                    time.sleep(min(.5, remaining))
        raise GateFailure()

    def preserved_config(self):
        # These are configuration/credentials, unlike mutable peer/tracker caches.
        result = {str(self.data / name): optional_hash(self.data / name) for name in
                  ['auth.json', 'discovery-options.json', 'collector-options.json']}
        for unit in [self.unit] + ([] if self.oracle else [self.web_unit]):
            for key in ['FragmentPath', 'DropInPaths']:
                for path in shlex.split(self.show(key, unit)):
                    result[path] = optional_hash(path)
            env = self.show('EnvironmentFiles', unit)
            entries = re.findall(r'(\S+) \(ignore_errors=(?:yes|no)\)', env)
            require(not env or bool(entries))
            require(re.sub(r'\S+ \(ignore_errors=(?:yes|no)\)', '', env).strip() == '')
            for path in entries:
                result[path] = optional_hash(path)
        if not self.oracle:
            result[str(self.backend_store)] = optional_hash(self.backend_store)
        database = self.data / 'discovery.sqlite'
        if database.exists():
            db = sqlite3.connect(database.as_uri() + '?mode=ro', uri=True,
                                 timeout=10, isolation_level=None)
            try:
                settings = db.execute('SELECT id,enabled FROM settings ORDER BY id').fetchall()
                options = db.execute('SELECT id,value FROM collector_options ORDER BY id').fetchall()
                result['discovery_sqlite_settings_sha256'] = hashlib.sha256(
                    json.dumps([settings, options], sort_keys=True).encode()).hexdigest()
            finally:
                db.close()
        public = read_json(self.data / 'public-trackers.json')
        require(isinstance(public, dict) and isinstance(public.get('trackers', []), list))
        require(all(isinstance(value, str) for value in public.get('trackers', [])))
        result['_public_trackers'] = public
        return result

    def check_config(self):
        current = self.preserved_config()
        old_public = self.config['_public_trackers']
        new_public = current['_public_trackers']
        require({k: v for k, v in self.config.items() if k != '_public_trackers'} ==
                {k: v for k, v in current.items() if k != '_public_trackers'})
        require({k: v for k, v in old_public.items() if k != 'trackers'} ==
                {k: v for k, v in new_public.items() if k != 'trackers'})
        require(set(old_public.get('trackers', [])) <= set(new_public.get('trackers', [])))

    def login_token(self, timeout=3):
        if not self.password:
            return None
        request = urllib.request.Request('http://127.0.0.1:3000/api/v1/auth/login',
            data=json.dumps({'password': self.password}).encode(),
            headers={'Content-Type': 'application/json'}, method='POST')
        try:
            with self.http.open(request, timeout=timeout) as response:
                token = json.load(response)['token']
        except urllib.error.HTTPError as error:
            if error.code == 401:
                return None
            raise
        require(isinstance(token, str) and bool(token))
        self.api_token = token
        return token

    def authenticated_request(self, path, token, timeout=3):
        deadline = time.monotonic() + timeout
        token = getattr(self, 'api_token', token)
        for attempt in range(2):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('authenticated request deadline')
            request = urllib.request.Request('http://127.0.0.1:3000' + path,
                headers={'Authorization': 'Bearer ' + token})
            try:
                with self.http.open(request, timeout=remaining) as response:
                    require(response.status == 200)
                    return json.load(response)
            except urllib.error.HTTPError as error:
                if error.code != 401 or attempt != 0:
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError('authenticated request deadline')
                token = self.login_token(timeout=remaining)
                require(token is not None)
        raise GateFailure()

    def authenticated_inventory(self):
        token = self.login_token()
        if token is None:
            return None
        rows = self.authenticated_request('/api/v1/torrents', token)
        require(isinstance(rows, list))
        result = {}
        for row in rows:
            identity, status = row['id'], row['status']
            require(isinstance(identity, str) and identity not in result and isinstance(status, str))
            result[identity] = status
        return result

    def journal(self, pid):
        command = ['journalctl'] + ([] if self.oracle else ['--user'])
        command += ['-u', self.unit, '_PID=' + str(pid), '--no-pager', '-o', 'cat']
        return self.command(command)

    def check_recovery_errors(self, logs):
        require(all(message not in logs for message in [
            'failed to restore interrupted torrent task',
            'startup task recovery failed',
            'startup recovery worker failed',
        ]))

    def verify_startup(self, pid, stopped, api_was_available):
        self.phase = 'startup_verify'
        token = self.login_token()
        if token is None:
            require(not api_was_available)
            basis = empty_recovery_plan(stopped, self.config['_public_trackers'])
            require(basis is not None)
            # inventory_log has already matched all persisted task IDs. There is
            # no ready log in this release; this proves no work was eligible,
            # and is explicitly not a direct observation of the startup API.
            logs = self.journal(pid)
            self.check_recovery_errors(logs)
            self.record['startup_verification'] = dict(
                method='empty_persisted_plan', basis=basis, api_verified=False,
                phase_observed=None, recovery_required=False,
                task_count=len(stopped['ids']),
                journal_sha256=hashlib.sha256(logs.encode()).hexdigest())
            return
        started = time.monotonic()
        deadline = started + self.args.startup_timeout
        while True:
            remaining = deadline - time.monotonic()
            require(remaining > 0)
            require(self.show('ActiveState') == 'active' and self.show('MainPID') == str(pid))
            remaining = deadline - time.monotonic()
            require(remaining > 0)
            try:
                value = self.authenticated_request('/api/v1/startup', token,
                                                   timeout=min(3, remaining))
            except (OSError, ValueError):
                # Transient transport/JSON failure cannot establish readiness.
                value = None
            if value is not None:
                ready = validate_startup(value)
                if ready:
                    self.check_recovery_errors(self.journal(pid))
                    self.record['startup_verification'] = dict(
                        method='authenticated_startup_api', api_verified=True,
                        phase_observed='ready', total=value['total'],
                        completed=value['completed'], failed=value['failed'],
                        wait_seconds=round(time.monotonic() - started, 3))
                    return
            remaining = deadline - time.monotonic()
            require(remaining > 0)
            time.sleep(min(2, remaining))

    def inventory_log(self, pid, expected):
        for _ in range(40):
            logs = self.journal(pid)
            self.check_recovery_errors(logs)
            match = re.search(r'restored service task inventory[^\n]*task_ids=(\[[^\n]*\])', logs)
            if match:
                ids = sorted(json.loads(match.group(1)))
                require(ids == expected)
                self.record['inventory_log_sha256'] = hashlib.sha256(logs.encode()).hexdigest()
                self.record['restored_ids'] = ids
                return
            time.sleep(.5)
        raise GateFailure()

    def run(self):
        native = read_json(Path('/var/tmp/rb-stop045/native-smoke.json'))
        require(native.get('ok') is True and all(native.get('checks', {}).values()) and len(native.get('checks', {})) == 71)
        require(native.get('candidate_sha256') == self.args.newsha)
        require(0 < self.args.startup_timeout <= 1800)
        require(re.fullmatch('[0-9a-f]{64}', self.args.newsha) is not None)
        require(re.fullmatch('[0-9a-f]{64}', self.args.expected_old) is not None)
        require(self.show('ActiveState') == 'active')
        self.initial_active = True
        self.owner = regular(self.install).stat()
        require(sha(self.install) == self.args.expected_old)
        old_pid = int(self.show('MainPID'))
        require(old_pid > 0 and sha(Path('/proc') / str(old_pid) / 'exe') == self.args.expected_old)
        require(sha(regular(self.args.candidate)) == self.args.newsha)
        require(self.show('KillSignal') in ['2', 'SIGINT'])
        require(self.show('TimeoutStopUSec') in ['1min 30s', '90s', '90000000us'])
        self.auth_health()
        self.record['old_pid'] = old_pid
        process_env = (Path('/proc') / str(old_pid) / 'environ').read_bytes()
        process_env = dict(part.split(b'=', 1) for part in process_env.split(b'\0') if b'=' in part)
        self.password = process_env.get(b'RBITTORRENT_SERVICE_PASSWORD', b'').decode()
        del process_env
        if not self.oracle:
            self.web_active = self.show('ActiveState', self.web_unit) == 'active'
            self.web = Path(self.show('WorkingDirectory', self.web_unit))
            require(self.web == self.install.parent / 'web' and self.web.is_dir() and not self.web.is_symlink())
            require(self.args.web_candidate is not None)
            candidate = Path(self.args.web_candidate)
            require(candidate.is_absolute() and candidate.is_dir() and not candidate.is_symlink())
            require(candidate != self.web and candidate.parent.resolve() == self.web.parent.resolve())
            require(candidate.stat().st_dev == self.web.stat().st_dev)
            for name in ['dist', 'node_modules', 'app']:
                require((candidate / name).is_dir())
            regular(candidate / 'package.json')
            require(not (candidate / '.rbittorrent-web').exists())
            if self.web_active:
                pid = int(self.show('MainPID', self.web_unit))
                raw_env = (Path('/proc') / str(pid) / 'environ').read_bytes()
                env = dict(part.split(b'=', 1) for part in raw_env.split(b'\0') if b'=' in part)
                require(env.get(b'RBITTORRENT_BACKENDS_FILE', b'').decode() == str(self.backend_store))
                self.request('/', 5173, parse=False)
                self.auth_health(5173)
            self.record['web_was_active'] = self.web_active
        else:
            require(self.args.web_candidate is None)
        self.config = self.preserved_config()
        if not self.oracle:
            # An EnvironmentFile inside the swapped tree must already have an
            # identical staged copy; never discover its loss after switching.
            for path, digest in self.config.items():
                if not path.startswith('/') or digest is None:
                    continue
                try:
                    relative = Path(path).relative_to(self.web)
                except ValueError:
                    continue
                require(optional_hash(Path(self.args.web_candidate) / relative) == digest)
        self.backup = Path(tempfile.mkdtemp(prefix='rb-files-045-', dir='/var/backups' if self.oracle else self.install.parent))
        self.backup.chmod(0o700)
        os.link(self.install, self.backup / 'rbittorrent-service')
        self.record['backup'] = str(self.backup)
        config_evidence = {k: v for k, v in self.config.items() if k != '_public_trackers'}
        config_evidence['public_trackers_settings_sha256'] = hashlib.sha256(
            json.dumps(self.config['_public_trackers'], sort_keys=True).encode()).hexdigest()
        save_json(self.backup / 'config-before.json', config_evidence)
        print(json.dumps({'phase':'ready_audit','mode':self.args.mode}), flush=True)
        self.phase = 'ready_audit'
        baseline = read_json(regular(self.args.ready_baseline)) if self.args.ready_baseline else None
        if baseline is not None:
            require(all(isinstance(k, str) and isinstance(v, str) and re.fullmatch('[0-9a-f]{64}', v) for k, v in baseline.items()))
            self.record['ready_baseline_sha256'] = sha(self.args.ready_baseline)
            self.record['ready_baseline_records'] = len(baseline)
        ready = ready_inventory(self.data, baseline) if self.oracle else {}
        save_json(self.backup / 'ready-before.json', ready)
        # Inventory sampling follows the potentially long read-only ready audit.
        self.phase = 'stop'
        api_before = self.authenticated_inventory()
        self.record['authenticated_inventory_available'] = api_before is not None
        before = task_state(self.data)
        if api_before is None:
            basis = empty_recovery_plan(before, self.config['_public_trackers'])
            self.record['startup_preflight'] = dict(api_available=False,
                empty_plan_basis=basis, recovery_verifiable=basis is not None)
            require(basis is not None)
        if api_before is not None:
            require(sorted(api_before) == before['ids'])
            save_json(self.backup / 'api-before.json', api_before)
        self.check_config()
        save_json(self.backup / 'before-identities.json', {'ids': before['ids'], 'manual': before['manual']})
        require(self.show('ActiveState') == 'active' and self.show('MainPID') == str(old_pid))
        require(sha(self.install) == self.args.expected_old)
        require(sha(Path('/proc') / str(old_pid) / 'exe') == self.args.expected_old)
        start = time.monotonic()
        print(json.dumps({'phase':'stopping','tasks':len(before['ids'])}), flush=True)
        self.stop_attempted = True
        self.clean_stop()
        self.record['stop_seconds'] = round(time.monotonic() - start, 3)
        self.phase = 'stopped_snapshot'
        stopped = task_state(self.data)
        # Snapshot is diagnostic/recovery material; rollback never overlays it.
        # Program rollback only; never copy or overlay live task/auth data.
        extra = self.backup / 'sidecars'
        extra.mkdir(mode=0o700)
        # No task or payload sidecar backup is created.
        inventory_preserved(before, stopped)
        if api_before is None:
            require(empty_recovery_plan(stopped, self.config['_public_trackers']) is not None)
        self.check_config()
        require(sha(self.install) == self.args.expected_old)
        if not self.oracle:
            self.phase = 'web_stop'
            if self.web_active:
                self.web_stopped = True
                self.clean_stop(self.web_unit)
            else:
                require(self.show('MainPID', self.web_unit) == '0')
            self.check_config()
        self.phase = 'binary_switch'
        # Conservatively mark before replace: directory fsync can fail after the
        # atomic rename already committed, and rollback must still restore it.
        self.installed = True
        replace_binary(self.args.candidate, self.install, self.args.newsha, self.owner)
        if not self.oracle:
            self.phase = 'web_switch'
            self.web_moved = True
            os.rename(self.web, self.backup / 'web')
            self.web_installed = True
            os.rename(self.args.web_candidate, self.web)
            sync_directory(self.web.parent)
            sync_directory(self.backup)
        print(json.dumps({'phase':'starting'}), flush=True)
        self.phase = 'start_verify'
        self.control('start')
        self.await_health()
        require(self.show('ActiveState') == 'active')
        pid = int(self.show('MainPID'))
        require(pid > 0 and sha(Path('/proc') / str(pid) / 'exe') == self.args.newsha)
        self.inventory_log(pid, stopped['ids'])
        self.verify_startup(pid, stopped, api_before is not None)
        after = task_state(self.data)
        inventory_preserved(stopped, after)
        if api_before is not None:
            api_after = self.authenticated_inventory()
            require(api_after is not None and sorted(api_after) == stopped['ids'])
            for identity in stopped['manual']:
                if identity in api_after:
                    require(api_after[identity] in ['stopped', 'failed', 'metadata_failed', 'completed'])
            save_json(self.backup / 'api-after.json', api_after)
            self.record['authenticated_inventory_preserved'] = True
        self.check_config()
        self.record.update(new_pid=pid, task_count=len(after['ids']), v1_count=len(after['files']), v2_count=len(after['v2']), pending_count=len(after['pending']))
        if self.oracle:
            self.phase = 'ready_verify'
            after_ready = ready_inventory(self.data)
            save_json(self.backup / 'ready-after.json', after_ready)
            require(all(after_ready.get(key) == value for key, value in ready.items()))
            self.record.update(ready_before=len(ready), ready_after=len(after_ready), ready_preserved=True)
        elif self.web_active:
            self.phase = 'web_verify'
            self.control('start', self.web_unit)
            self.await_health(5173)
            require(self.request('/', 5173, parse=False))
            require(self.show('ActiveState', self.web_unit) == 'active')
        self.check_config()
        require(self.show('MainPID') == str(pid))
        require(sha(self.install) == self.args.newsha)
        expected_version = {'version': '0.4.5', 'commit': 'ddf4ee6f1629fd7ccce899ee454cd312b74f99ab', 'dirty': False}
        require(self.request('/api/v1/version') == expected_version)
        self.record['expected_version'] = expected_version
        self.record.update(status='deployed', progress_preserved=True, manual_stops_preserved=True,
                           auth_and_config_preserved=True, state_overlaid=False)

    def rollback(self):
        self.phase = 'rollback'
        if not self.stop_attempted:
            return
        # Do not overwrite artifacts while a failed start still has a live PID.
        if self.installed:
            if self.show('MainPID') != '0' or self.show('ActiveState') not in ['inactive', 'failed']:
                self.clean_stop()
            else:
                # A new executable may fail during startup; its old Result then
                # describes that failed start, not an unclean running-process stop.
                require(self.show('MainPID') == '0')
        if self.web_moved and (self.backup / 'web').exists():
            if self.show('MainPID', self.web_unit) != '0':
                self.clean_stop(self.web_unit)
            if self.web.exists():
                os.rename(self.web, self.backup / 'failed-web')
            os.rename(self.backup / 'web', self.web)
            sync_directory(self.web.parent)
        if self.installed:
            replace_binary(self.backup / 'rbittorrent-service', self.install, self.args.expected_old, self.owner)
        self.control('start')
        self.await_health()
        require(self.show('ActiveState') == 'active')
        pid = int(self.show('MainPID'))
        require(sha(Path('/proc') / str(pid) / 'exe') == self.args.expected_old)
        if self.web_active:
            self.control('start', self.web_unit)
            self.await_health(5173)
        self.record.update(rolled_back=True, rollback_pid=pid, state_overlaid=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=['debian', 'oracle'])
    parser.add_argument('candidate', type=Path)
    parser.add_argument('newsha')
    parser.add_argument('expected_old')
    parser.add_argument('--web-candidate', type=Path)
    parser.add_argument('--ready-baseline', type=Path)
    parser.add_argument('--startup-timeout', type=int, default=1800,
                        help='authenticated recovery wait deadline in seconds, at most 1800')
    args = parser.parse_args()
    os.umask(0o077)
    deploy = Deployment(args)
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(InterruptedError()))
    status = 0
    try:
        deploy.run()
    except BaseException as error:
        status = 1
        deploy.record.update(status='failed', failure_phase=deploy.phase, failure_type=type(error).__name__)
        try:
            deploy.rollback()
        except BaseException as rollback_error:
            deploy.record.update(rolled_back=False, rollback_failure_phase=deploy.phase,
                                 rollback_failure_type=type(rollback_error).__name__)
    finally:
        deploy.record['finished_at'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        if deploy.backup is not None:
            try:
                save_json(deploy.backup / 'deployment.json', deploy.record)
            except BaseException as record_error:
                status = 1
                deploy.record['record_write_failure_type'] = type(record_error).__name__
        print(json.dumps(deploy.record, sort_keys=True), flush=True)
    return status


if __name__ == '__main__':
    raise SystemExit(main())
