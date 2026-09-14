#!/usr/bin/env python3
"""Repeatable rbittorrent discovery catalogue synchronization using SQLite backups."""
import os
from pathlib import Path
import sqlite3
import time

# This script is sent over SSH as code; passwords and tokens are never required.
import argparse
import base64
from contextlib import closing
import fcntl
import hashlib
import json
import lzma
from concurrent.futures import ThreadPoolExecutor
import shlex
import shutil
import subprocess
import sys
import tempfile
import urllib.request



def regular_path(path):
    path = Path(path).absolute()
    if any(p.is_symlink() for p in (path, *path.parents)) or not path.is_file():
        raise ValueError('database must be an existing regular file without symlink parents')
    return path


def snapshot(source, output, timeout=300):
    """Include committed WAL data without stopping the source or copying a live file."""
    source = regular_path(source)
    output = Path(output).absolute()
    if any(p.is_symlink() for p in output.parents):
        raise ValueError('snapshot directory must not contain symlinks')
    fd = os.open(output, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)
    deadline = time.monotonic() + timeout

    def progress(status, remaining, total):
        if time.monotonic() > deadline:
            raise TimeoutError('SQLite snapshot deadline exceeded')

    try:
        with closing(sqlite3.connect(source.as_uri() + '?mode=ro', uri=True)) as src:
            # Pin one read view so concurrent commits cannot restart each backup batch.
            # DELETE-journal writers may briefly wait; WAL writers can continue.
            src.execute('BEGIN')
            src.execute('SELECT count(*) FROM sqlite_master').fetchone()
            with closing(sqlite3.connect(output)) as dst:
                src.backup(dst, pages=1024, progress=progress, sleep=0.1)
                src.rollback()  # Release the source read lock before checking the copy.
                dst.execute('PRAGMA journal_mode=DELETE')
                if dst.execute('PRAGMA quick_check').fetchall() != [('ok',)]:
                    raise ValueError('snapshot integrity check failed')
        with output.open('rb') as stream:
            os.fsync(stream.fileno())
    except BaseException:
        output.unlink(missing_ok=True)
        raise


DEFAULT_SOURCE = '/var/lib/rbittorrent/.rbittorrent/discovery.sqlite'
DEFAULT_TARGET = '/data/repository/user/Videos/_videos/rbittorrent/.rbittorrent/discovery.sqlite'
TABLES = {'torrents', 'settings', 'collector_options', 'discovery_aliases', 'storage_pause'}
COLUMNS = ['id', 'name', 'total_bytes', 'file_count', 'first_seen', 'last_seen',
           'observations', 'source', 'status', 'attempts', 'next_retry_at', 'error',
           'raw_info', 'files', 'version', 'v1_hash', 'v2_hash']
UNITS = ['rbittorrent.service', 'rbittorrent-web.service']


def digest(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest() if hasattr(hashlib, 'file_digest') else _digest(stream)


def _digest(stream):
    value = hashlib.sha256()
    for chunk in iter(lambda: stream.read(1024 * 1024), b''):
        value.update(chunk)
    return value.hexdigest()


def inspect_database(path):
    path = regular_path(path)
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as db:
        if db.execute('PRAGMA quick_check').fetchall() != [('ok',)]:
            raise ValueError('SQLite integrity check failed')
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if tables != TABLES or [r[1] for r in db.execute('PRAGMA table_info(torrents)')] != COLUMNS:
            raise ValueError('unsupported discovery schema; upgrade/check both services first')
        if db.execute("SELECT count(*) FROM sqlite_master WHERE type IN ('trigger','view')").fetchone()[0]:
            raise ValueError('unexpected database triggers or views')
        return {'bytes': path.stat().st_size, 'states': dict(db.execute('SELECT status,count(*) FROM torrents GROUP BY status'))}


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def prepare_replacement(source, target, validate_target=True):
    """Create a durable same-directory candidate; never modify target here."""
    target = regular_path(target)
    inspect_database(source)
    if validate_target:
        inspect_database(target)
    fd, name = tempfile.mkstemp(prefix='.discovery-sync-ready-', dir=target.parent)
    os.close(fd)
    candidate = Path(name)
    try:
        with Path(source).open('rb') as src, candidate.open('wb') as dst:
            shutil.copyfileobj(src, dst, 1024 * 1024)
            dst.flush()
            os.fsync(dst.fileno())
        if digest(candidate) != digest(source):
            raise ValueError('candidate checksum mismatch')
        return candidate
    except BaseException:
        candidate.unlink(missing_ok=True)
        raise


def systemctl(*args, check=True):
    return subprocess.run(['systemctl', '--user', *args], check=check,
                          capture_output=True, text=True, timeout=120)


def active_units():
    result = []
    for unit in UNITS:
        state = systemctl('is-active', unit, check=False).stdout.strip()
        if state not in {'active', 'inactive', 'failed'}:
            raise ValueError('service is transitioning or unavailable: ' + unit)
        if state == 'active':
            result.append(unit)
    return result


def restart_units(active):
    for unit in UNITS:
        if unit in active:
            systemctl('start', unit)
    if active:
        deadline = time.monotonic() + 90
        while True:
            try:
                if UNITS[0] in active:
                    with urllib.request.urlopen('http://127.0.0.1:3000/api/v1/health', timeout=2) as response:
                        if json.load(response) != {'status': 'ok'}:
                            raise ValueError('API health check failed')
                if UNITS[1] in active:
                    with urllib.request.urlopen('http://127.0.0.1:5173', timeout=2) as response:
                        if response.status != 200:
                            raise ValueError('Web health check failed')
                if all(systemctl('is-active', unit, check=False).stdout.strip() == 'active' for unit in active):
                    return
            except (OSError, ValueError):
                pass
            if time.monotonic() >= deadline:
                raise TimeoutError('service health did not recover')
            time.sleep(1)


def clear_sidecars(target):
    # Call only with service stopped, when installing a verified standalone snapshot.
    for suffix in ('-wal', '-shm', '-journal'):
        path = Path(str(target) + suffix)
        if path.is_symlink():
            raise ValueError('database sidecar is a symlink')
        path.unlink(missing_ok=True)


def install_snapshot(source, target):
    target = regular_path(target)
    lock = target.parent / '.discovery-sync.lock'
    fd = os.open(lock, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'w') as guard:
        fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        candidate = prepare_replacement(source, target)
        active = active_units()
        backup_dir = Path(tempfile.mkdtemp(prefix='discovery-backup-', dir=target.parent))
        backup = backup_dir / 'discovery.sqlite'
        replaced = False
        stop_attempted = False
        try:
            stop_attempted = True
            # Stop Web explicitly: Requires= makes it stop with API on this host.
            systemctl('stop', *reversed(UNITS))
            before = inspect_database(target)
            snapshot(target, backup)
            sync_directory(backup_dir)
            with closing(sqlite3.connect(target)) as db:
                db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
                db.execute('PRAGMA journal_mode=DELETE')
            clear_sidecars(target)
            os.replace(candidate, target)
            replaced = True
            sync_directory(target.parent)
            installed_hash = digest(target)
            restart_units(active)
            report = {'mode': 'replace', 'backup': str(backup), 'source_sha256': installed_hash,
                      'before': before, 'restored_units': active, 'health': 'ok' if active else 'services were stopped'}
            (backup_dir / 'sync-report.json').write_text(json.dumps(report, indent=2) + '\n')
            os.chmod(backup_dir / 'sync-report.json', 0o600)
            return report
        except BaseException:
            if replaced:
                systemctl('stop', *reversed(UNITS))
                rollback = prepare_replacement(backup, target, validate_target=False)
                clear_sidecars(target)
                os.replace(rollback, target)
                sync_directory(target.parent)
            if stop_attempted:
                restart_units(active)
            raise
        finally:
            candidate.unlink(missing_ok=True)


def worker(args):
    action = args[0]
    if action == '_inspect':
        print(json.dumps(inspect_database(args[1])))
    elif action == '_export':
        # The source service keeps running; SQLite backup includes committed WAL.
        with tempfile.TemporaryDirectory(prefix='rb-discovery-export-') as directory:
            output = Path(directory).resolve() / 'snapshot.sqlite'
            snapshot(args[1], output)
            inspect_database(output)
            with output.open('rb') as stream:
                shutil.copyfileobj(stream, sys.stdout.buffer, 1024 * 1024)
    elif action == '_prepare-export':
        directory = Path(tempfile.mkdtemp(prefix='rb-discovery-packed-')).resolve()
        try:
            raw = directory / 'snapshot.sqlite'
            snapshot(args[1], raw)
            inspect_database(raw)
            packed = directory / 'snapshot.xz'
            with raw.open('rb') as src, lzma.open(packed, 'wb', preset=3) as dst:
                shutil.copyfileobj(src, dst, 1024 * 1024)
            os.chmod(packed, 0o600)
            print(json.dumps({'path': str(packed), 'bytes': packed.stat().st_size,
                              'raw_bytes': raw.stat().st_size, 'sha256': digest(raw)}))
        except BaseException:
            shutil.rmtree(directory)
            raise
    elif action == '_read-packed':
        path = regular_path(args[1])
        if path.name != 'snapshot.xz' or not path.parent.name.startswith('rb-discovery-packed-'):
            raise ValueError('unexpected export path')
        offset, size = int(args[2]), int(args[3])
        if offset < 0 or size < 0 or offset + size > path.stat().st_size:
            raise ValueError('invalid export range')
        with path.open('rb') as stream:
            stream.seek(offset)
            while size:
                data = stream.read(min(size, 1024 * 1024))
                if not data:
                    raise ValueError('short export')
                sys.stdout.buffer.write(data)
                size -= len(data)
    elif action == '_remove-packed':
        path = regular_path(args[1])
        if path.name != 'snapshot.xz' or not path.parent.name.startswith('rb-discovery-packed-'):
            raise ValueError('unexpected export cleanup path')
        shutil.rmtree(path.parent)
    elif action == '_receive':
        target = regular_path(args[1])
        fd, name = tempfile.mkstemp(prefix='.discovery-sync-upload-', dir=target.parent)
        try:
            with os.fdopen(fd, 'wb') as stream:
                shutil.copyfileobj(sys.stdin.buffer, stream, 1024 * 1024)
                stream.flush()
                os.fsync(stream.fileno())
            if digest(name) != args[2]:
                raise ValueError('transfer checksum mismatch')
            inspect_database(name)
            print(name)
        except BaseException:
            Path(name).unlink(missing_ok=True)
            raise
    elif action == '_install':
        print(json.dumps(install_snapshot(args[1], args[2])))
    elif action == '_cleanup':
        path = Path(args[1])
        if not path.name.startswith('.discovery-sync-upload-'):
            raise ValueError('unexpected cleanup path')
        regular_path(path).unlink()
    else:
        raise ValueError('unknown worker command')


def ssh_command(host, code, args, sudo=False):
    if host.startswith('-') or any(c.isspace() for c in host):
        raise ValueError('invalid SSH host')
    loader = 'import base64;exec(compile(base64.b64decode(' + repr(base64.b64encode(code).decode()) + '),"sync-discovery.py","exec"))'
    remote = (['sudo', '-n'] if sudo else []) + ['python3', '-c', loader, *args]
    return ['ssh', '-C', '-o', 'IPQoS=none', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=15',
            '-o', 'ServerAliveInterval=15', '-o', 'ServerAliveCountMax=3', host, shlex.join(remote)]


def publish_local(source, output):
    """Publish a standalone local copy, never a running service database."""
    output = Path(output).absolute()
    if '.rbittorrent' in output.parts or any(p.is_symlink() for p in (output, *output.parents)):
        raise ValueError('local output must be a standalone file outside .rbittorrent, without symlinks')
    inspect_database(source)
    lock = output.with_name('.' + output.name + '.sync.lock')
    fd = os.open(lock, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'w') as guard:
        fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if any(Path(str(output) + suffix).exists() for suffix in ('-wal', '-shm', '-journal')):
            raise ValueError('local output has SQLite sidecars; close its database users first')
        backup = None
        if output.exists():
            inspect_database(output)
            directory = Path(tempfile.mkdtemp(prefix='discovery-backup-', dir=output.parent))
            backup = directory / 'discovery.sqlite'
            snapshot(output, backup)
            sync_directory(directory)
        with tempfile.TemporaryDirectory(prefix='.discovery-local-', dir=output.parent) as directory:
            candidate = Path(directory) / 'discovery.sqlite'
            with Path(source).open('rb') as src, candidate.open('xb') as dst:
                os.chmod(candidate, 0o600)
                shutil.copyfileobj(src, dst, 1024 * 1024)
                dst.flush()
                os.fsync(dst.fileno())
            if digest(candidate) != digest(source):
                raise ValueError('local snapshot checksum mismatch')
            os.replace(candidate, output)
            sync_directory(output.parent)
        return {'local_output': str(output), 'sha256': digest(output),
                'backup': str(backup) if backup else None}


def main():
    parser = argparse.ArgumentParser(description='Replace Debian discovery.sqlite from a consistent source snapshot. Default: preview only.')
    parser.add_argument('--source-host', default='203.0.113.10', help='SSH config host or user@host')
    parser.add_argument('--target-local', action='store_true', help='run on Debian itself; install target DB locally without SSH to itself')
    parser.add_argument('--target-host', default='user@192.0.2.214')
    parser.add_argument('--source-db', default=DEFAULT_SOURCE)
    parser.add_argument('--target-db', default=DEFAULT_TARGET)
    parser.add_argument('--local-output', default=str(Path.cwd() / 'discovery.sqlite'), help='standalone local copy (default: current directory/discovery.sqlite)')
    parser.add_argument('--from-debian', action='store_true', help='copy the target Debian database locally over LAN; implies --local-only')
    parser.add_argument('--local-only', action='store_true', help='save locally without connecting to or changing Debian')
    parser.add_argument('--no-source-sudo', action='store_true', help='source SSH user can already read the DB')
    parser.add_argument('--apply', action='store_true', help='back up and replace the entire target DB, including collector settings')
    args = parser.parse_args()
    if args.from_debian:
        args.source_host = args.target_host
        args.source_db = args.target_db
        args.no_source_sudo = True
        args.local_only = True
    code = Path(__file__).read_bytes()

    def remote(host, values, **kwargs):
        command = [sys.executable, str(Path(__file__).resolve()), *values] if args.target_local and host == args.target_host else ssh_command(host, code, values, host == args.source_host and not args.no_source_sudo)
        return subprocess.run(command, check=True, timeout=1800, **kwargs)

    source = json.loads(remote(args.source_host, ['_inspect', args.source_db], capture_output=True).stdout)
    target = None if args.local_only else json.loads(remote(args.target_host, ['_inspect', args.target_db], capture_output=True).stdout)
    print(json.dumps({'mode': 'apply' if args.apply else 'preview', 'source': source, 'target': target, 'local_output': args.local_output}), flush=True)
    if not args.apply:
        print('Preview only. Use --apply to replace the entire discovery database; downloads and checkpoints are separate.')
        return
    uploaded = None
    with tempfile.TemporaryDirectory(prefix='rb-discovery-sync-') as directory:
        local = Path(directory).resolve() / 'source.sqlite'
        try:
            export = json.loads(remote(args.source_host, ['_prepare-export', args.source_db], capture_output=True).stdout)
            try:
                print(json.dumps({'compressed_bytes': export['bytes'], 'raw_bytes': export['raw_bytes'], 'parallel_streams': 8}), flush=True)
                def download_part(index):
                    begin = export['bytes'] * index // 8
                    end = export['bytes'] * (index + 1) // 8
                    part = Path(directory) / ('part-' + str(index))
                    with part.open('xb') as stream:
                        os.chmod(part, 0o600)
                        remote(args.source_host, ['_read-packed', export['path'], str(begin), str(end - begin)], stdout=stream)
                    if part.stat().st_size != end - begin:
                        raise ValueError('short compressed transfer')
                    return part
                with ThreadPoolExecutor(max_workers=8) as pool:
                    parts = list(pool.map(download_part, range(8)))
                packed = Path(directory) / 'snapshot.xz'
                with packed.open('xb') as stream:
                    os.chmod(packed, 0o600)
                    for part in parts:
                        with part.open('rb') as piece:
                            shutil.copyfileobj(piece, stream, 1024 * 1024)
                with lzma.open(packed, 'rb') as src, local.open('xb') as dst:
                    os.chmod(local, 0o600)
                    remaining = export['raw_bytes']
                    while remaining:
                        chunk = src.read(min(remaining, 1024 * 1024))
                        if not chunk:
                            raise ValueError('short decompressed snapshot')
                        dst.write(chunk)
                        remaining -= len(chunk)
                    if src.read(1):
                        raise ValueError('oversized decompressed snapshot')
                if digest(local) != export['sha256']:
                    raise ValueError('source snapshot checksum mismatch')
            finally:
                remote(args.source_host, ['_remove-packed', export['path']], capture_output=True)
            inspect_database(local)
            checksum = digest(local)
            print(json.dumps({'snapshot_sha256': checksum, 'bytes': local.stat().st_size}), flush=True)
            print(json.dumps(publish_local(local, args.local_output)), flush=True)
            if args.local_only:
                return
            with local.open('rb') as stream:
                uploaded = remote(args.target_host, ['_receive', args.target_db, checksum], stdin=stream, stdout=subprocess.PIPE).stdout.decode().strip()
            result = remote(args.target_host, ['_install', uploaded, args.target_db], capture_output=True)
            print(result.stdout.decode().strip())
        finally:
            if uploaded:
                remote(args.target_host, ['_cleanup', uploaded], capture_output=True)


if __name__ == '__main__':
    try:
        if len(sys.argv) > 1 and sys.argv[1].startswith('_'):
            worker(sys.argv[1:])
        else:
            main()
    except Exception as error:
        # Avoid printing command lines (the entire worker source) or database contents.
        print('Sync failed: ' + type(error).__name__ + ': ' + (str(error) if not isinstance(error, subprocess.CalledProcessError) else 'SSH/worker failed; inspect the last completed stage'), file=sys.stderr)
        sys.exit(1)
