#!/usr/bin/env python3
"""Measure Stop/SIGTERM during real recovery in new, isolated fixture directories."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import queue
import shutil
import signal
import socket
import subprocess
import time
import threading
import urllib.error
import urllib.request

PHASES = tuple(name + '_ns' for name in (
    'path', 'open', 'seek', 'allocate', 'read', 'hash', 'checkpoint',
    'lock_wait', 'state', 'other'))


def sha(path):
    result = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            result.update(block)
    return result.hexdigest()


WORK_PHASES = tuple('work_' + name + '_ns' for name in ('path', 'open', 'seek', 'allocate', 'read', 'state', 'other', 'hash'))

HASH_FIELDS = ('hash_jobs', 'hash_queue_ns', 'hash_queue_max_ns',
               'hash_observe_ns', 'hash_observe_max_ns', 'hash_run_max_ns', 'hash_lifecycle_ns')


READ_FIELDS = ('read_jobs', 'read_prepare_ns', 'read_queue_ns', 'read_run_ns',
               'read_observe_ns', 'read_lifecycle_ns')


def validate_read_lifecycle(event, piece_kib, blocking_read_max_kib=16):
    if type(blocking_read_max_kib) is not int or not 1 <= blocking_read_max_kib <= 2048 or blocking_read_max_kib & (blocking_read_max_kib - 1):
        raise ValueError('blocking read bound must be a power of two in 1..2048')
    expected_mode = ('blocking_piece' if piece_kib <= blocking_read_max_kib else 'async_piece') if event['pipeline'] else 'serial'
    if event.get('read_mode') != expected_mode:
        raise ValueError('read mode differs from pipeline algorithm')
    if expected_mode != 'blocking_piece':
        if any(event[key] for key in READ_FIELDS):
            raise ValueError('async/serial read mode must report zero blocking read jobs and durations')
        return
    jobs = event['read_jobs']
    if jobs != event['pieces_considered'] or event['pieces_read'] > jobs:
        raise ValueError('read jobs do not conserve considered pieces')
    if not jobs and any(event[key] for key in READ_FIELDS[1:]):
        raise ValueError('zero read jobs cannot contain read durations')
    if event['read_lifecycle_ns'] != event['read_queue_ns'] + event['read_run_ns'] + event['read_observe_ns']:
        raise ValueError('read lifecycle does not conserve queue/run/observe intervals')
    if event['read_prepare_ns'] + event['read_lifecycle_ns'] > event['pipeline_ns']:
        raise ValueError('read preparation and lifecycle exceed containing pipeline interval')
    if sum(event[key] for key in WORK_PHASES if key != 'work_hash_ns') > event['read_run_ns']:
        raise ValueError('read work exceeds containing worker run interval')


def validate_hash_lifecycle(event, cancelled=False):
    if not event['pipeline']:
        if any(event[key] for key in HASH_FIELDS):
            raise ValueError('serial fallback must report zero hash lifecycle fields')
        return
    jobs = event['hash_jobs']
    reads = event['pieces_read']
    if not jobs <= reads <= jobs + int(cancelled):
        raise ValueError('hash jobs do not conserve completed reads')
    if not jobs and any(event[key] for key in (*HASH_FIELDS[1:], 'work_hash_ns')):
        raise ValueError('zero hash jobs cannot contain hash durations')
    for total, maximum in (('hash_queue_ns', 'hash_queue_max_ns'),
                           ('hash_observe_ns', 'hash_observe_max_ns'),
                           ('work_hash_ns', 'hash_run_max_ns')):
        if not event[maximum] <= event[total] <= jobs * event[maximum]:
            raise ValueError('hash maximum and aggregate do not conserve jobs: ' + total)
    if event['hash_lifecycle_ns'] != event['hash_queue_ns'] + event['work_hash_ns'] + event['hash_observe_ns']:
        raise ValueError('hash lifecycle does not conserve queue/run/observe intervals')
    if event['hash_lifecycle_ns'] > event['pipeline_ns']:
        raise ValueError('hash lifecycle exceeds containing pipeline interval')
    if sum(event[key] for key in WORK_PHASES if key != 'work_hash_ns') > event['pipeline_ns']:
        raise ValueError('read work exceeds containing pipeline interval')


def cancellation_event(log, identity, kind, pieces, payload_bytes, piece_kib=16, pipeline_min_kib=1, blocking_read_max_kib=16):
    lines = [re.sub(r'\x1b\[[0-9;]*m', '', line) for line in log.splitlines()
             if 'rbittorrent::recovery_timing:' in line]
    if len(lines) != 1 or 'recovery timing' not in lines[0]:
        raise ValueError('expected exactly one recovery event')
    pairs = re.findall(r'(\w+)=([^\s]+)', lines[0].split('rbittorrent::recovery_timing:', 1)[1])
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError('duplicate event field')
    for name in ('task_id', 'backend', 'operation', 'outcome'):
        fields[name] = fields.get(name, '').strip('"')
    expected = dict(task_id=identity, backend='v2' if kind == 'v2' else 'v1',
                    operation='resume_v2' if kind == 'v2' else 'add_file', outcome='cancelled')
    if any(fields.get(name) != value for name, value in expected.items()):
        raise ValueError('event identity, operation or cancellation outcome mismatch')
    names = ('schema', 'elapsed_ns', 'pieces_considered', 'pieces_read',
             'pieces_verified', 'pieces_invalid', 'bytes_read', 'open_attempts', 'opens',
             'read_attempts', 'read_errors', 'checkpoint_attempts', 'checkpoint_writes', *PHASES)
    for name in names:
        if not re.fullmatch(r'[0-9]+', fields.get(name, '')):
            raise ValueError('missing or invalid numeric field: ' + name)
        fields[name] = int(fields[name])
        if fields[name] > 2**64 - 1:
            raise ValueError('numeric field exceeds u64: ' + name)
    if fields['schema'] not in (1, 2, 3, 4) or fields['elapsed_ns'] <= 0:
        raise ValueError('unsupported schema or empty duration')
    exclusive = PHASES
    pipeline = False
    if fields['schema'] >= 2:
        if fields.get('pipeline') not in ('0', '1'):
            raise ValueError('missing or invalid pipeline 0/1 flag')
        fields['pipeline'] = int(fields['pipeline'])
        pipeline = fields['pipeline'] == 1
        if pipeline != (pipeline_min_kib <= piece_kib <= 2048):
            raise ValueError('pipeline mode disagrees with piece-size bound')
        for name in ('pipeline_ns', *WORK_PHASES):
            if not re.fullmatch(r'[0-9]+', fields.get(name, '')):
                raise ValueError('missing or invalid pipeline phase: ' + name)
            fields[name] = int(fields[name])
            if fields[name] > 2**64 - 1:
                raise ValueError('pipeline phase exceeds u64')
        if not pipeline and any(fields[name] for name in ('pipeline_ns', *WORK_PHASES)):
            raise ValueError('serial fallback contains pipeline work')
        exclusive = (*PHASES, 'pipeline_ns')
    elif any(name in fields for name in ('pipeline', 'pipeline_ns', *WORK_PHASES)):
        raise ValueError('schema 1 cannot contain pipeline timing')
    if fields['schema'] >= 3:
        for name in HASH_FIELDS:
            if not re.fullmatch(r'[0-9]+', fields.get(name, '')):
                raise ValueError('missing or invalid hash lifecycle field: ' + name)
            fields[name] = int(fields[name])
            if fields[name] > 2**64 - 1:
                raise ValueError('hash lifecycle field exceeds u64: ' + name)
        validate_hash_lifecycle(fields, cancelled=True)
    elif any(name in fields for name in HASH_FIELDS):
        raise ValueError('historical schema cannot contain hash lifecycle fields')
    if fields['schema'] == 4:
        if 'read_mode' in fields and fields['read_mode'].startswith('"'):
            fields['read_mode'] = json.loads(fields['read_mode'])
        for name in READ_FIELDS:
            if not re.fullmatch(r'[0-9]+', fields.get(name, '')):
                raise ValueError('missing or invalid read lifecycle field: ' + name)
            fields[name] = int(fields[name])
            if fields[name] > 2**64 - 1:
                raise ValueError('read lifecycle field exceeds u64: ' + name)
        validate_read_lifecycle(fields, piece_kib, blocking_read_max_kib)
    elif any(name in fields for name in ('read_mode', *READ_FIELDS)):
        raise ValueError('historical schema cannot contain blocking read lifecycle fields')
    if sum(fields[name] for name in exclusive) != fields['elapsed_ns']:
        raise ValueError('exclusive phase durations do not conserve elapsed time')
    if not 0 < fields['pieces_read'] < pieces:
        raise ValueError('cancellation must interrupt an already active, incomplete scan')
    if not fields['pieces_read'] <= fields['pieces_considered'] <= pieces:
        raise ValueError('invalid partial progress counters')
    classified = fields['pieces_verified'] + fields['pieces_invalid']
    if pipeline:
        if not 0 <= fields['pieces_read'] - classified <= 1:
            raise ValueError('pipeline cancellation may retain at most one unclassified read')
    elif classified != fields['pieces_read']:
        raise ValueError('completed piece classification does not conserve reads')
    if fields['pieces_considered'] > fields['pieces_read'] + 1:
        raise ValueError('complete-payload scan has excess issued reads')
    if fields['opens'] > fields['open_attempts'] or fields['read_errors'] > fields['read_attempts']:
        raise ValueError('open/read outcomes exceed attempts')
    if fields['pieces_read'] > fields['read_attempts'] or fields['read_attempts'] > fields['opens']:
        raise ValueError('piece/read/open counts are inconsistent')
    if fields['bytes_read'] > payload_bytes:
        raise ValueError('successful read bytes exceed fixture payload')
    if fields['checkpoint_attempts'] or fields['checkpoint_writes']:
        raise ValueError('cancelled partial scan must not commit partial verification')
    return fields


def request(base, path, method='GET'):
    req = urllib.request.Request(base + path, method=method,
                                 data=b'{}' if method == 'POST' else None,
                                 headers={'content-type': 'application/json'})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(req, timeout=1) as response:
        data = response.read()
        return response.status, json.loads(data) if data else None


def wait_until(operation, seconds=10):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        try:
            value = operation()
            if value:
                return value
        except (OSError, urllib.error.URLError) as error:
            last = str(error)
        time.sleep(.005)
    raise TimeoutError('condition not met; last transport error: ' + str(last))


def wait_for_exit(proc, seconds):
    """Observe blocking waitpid completion without Popen timeout polling quantization.

    The timestamp still includes waiter-thread scheduling; it is not the kernel's
    process-exit timestamp. The caller must kill/reap the process on timeout.
    """
    result = queue.Queue(maxsize=1)

    def waiter():
        try:
            proc.wait()
            result.put((time.monotonic_ns(), None))
        except Exception as error:
            result.put((None, error))

    threading.Thread(target=waiter, daemon=True).start()
    try:
        observed, error = result.get(timeout=seconds)
    except queue.Empty as error:
        raise subprocess.TimeoutExpired(proc.args, seconds) from error
    if error is not None:
        raise error
    return observed


def fixture_command(binary, args, prefix):
    with prefix.with_suffix('.stdout').open('wb') as stdout, prefix.with_suffix('.stderr').open('wb') as stderr:
        subprocess.run([str(binary), *args], stdout=stdout, stderr=stderr, check=True, timeout=180)
    return json.loads(prefix.with_suffix('.stdout').read_text())


def record_checkpoint_evidence(directory, before, after=None):
    """Archive the exact checkpoint set compared by the existing probe."""
    evidence = dict(schema_version=1, path_base='fixture/download',
                    before_sha256=before, after_sha256=after,
                    unchanged=None if after is None else before == after)
    (directory / 'checkpoint-sha256.json').write_text(json.dumps(evidence, indent=2) + '\n')


def sample(binary, fixture_binary, directory, kind, mode, mib, delay_ms, piece_kib=16, pipeline_min_kib=1, blocking_read_max_kib=16):
    directory.mkdir()
    fixture_root = directory / 'fixture'
    fixture = fixture_command(fixture_binary, ['prepare', '--root', str(fixture_root),
                              '--kind', kind, '--layout', 'single', '--condition', 'complete',
                              '--mib', str(mib), '--piece-kib', str(piece_kib)], directory / 'prepare')
    identity = fixture['identity']
    download = fixture_root / 'download'
    state = download / '.rbittorrent'
    before = {str(p.relative_to(download)): sha(p) for p in download.rglob('*')
              if p.is_file() and (p.name == 'files.json' or p.suffix == '.rbittorrent' or p.name.endswith('.v2.json'))}
    if not before:
        raise ValueError('fixture checkpoint is missing')
    record_checkpoint_evidence(directory, before)
    if kind == 'v2':
        uploads = state / 'uploads'
        uploads.mkdir()
        shutil.copyfile(fixture_root / 'source.torrent', uploads / (identity + '.torrent'))
        (state / 'managed-sources.json').write_text(json.dumps({identity: 'uploads/' + identity + '.torrent'}))
    (state / 'task-stop-reasons.json').write_text(json.dumps({identity: 'service_shutdown'}))
    (state / 'public-trackers.json').write_text(json.dumps(
        {'trackers': [], 'max_working_trackers': 20, 'auto_resume_interrupted': True}))
    with socket.socket() as reservation:
        reservation.bind(('127.0.0.1', 0))
        address = '127.0.0.1:' + str(reservation.getsockname()[1])
    log_path = directory / 'service.stderr'
    with log_path.open('wb') as log:
        proc = subprocess.Popen([str(binary), '--listen', address, '--download-directory', str(download),
                                 '--dht-listen', '127.0.0.1:0', '--dht-bootstrap', '127.0.0.1:9'],
                                stdout=subprocess.DEVNULL, stderr=log, start_new_session=True,
                                env={'RUST_LOG': 'warn,rbittorrent::recovery_timing=debug'})
        base = 'http://' + address
        try:
            def active():
                if proc.poll() is not None:
                    raise RuntimeError('service exited during startup')
                status = request(base, '/api/v1/startup')[1]
                return status['phase'] == 'recovering' and status['currentTaskId'] == identity
            wait_until(active)
            time.sleep(delay_ms / 1000)
            if not active():
                raise ValueError('scan completed before cancellation; sample is invalid')
            start = time.monotonic_ns()
            ack_ns = None
            if mode == 'stop':
                status, _ = request(base, '/api/v1/torrents/' + identity + '/stop', 'POST')
                if status != 204:
                    raise ValueError('Stop did not return 204')
                ack_ns = time.monotonic_ns() - start
                def terminal():
                    rows = request(base, '/api/v1/torrents')[1]
                    return (len(rows) == 1 and rows[0]['id'] == identity
                            and rows[0]['status'] == 'stopped'
                            and rows[0]['stopReason'] == 'user_stopped'
                            and request(base, '/api/v1/startup')[1]['phase'] == 'ready')
                wait_until(terminal)
                terminal_ns = time.monotonic_ns() - start
                os.killpg(proc.pid, signal.SIGTERM)
                wait_for_exit(proc, 15)
            else:
                os.killpg(proc.pid, signal.SIGTERM)
                terminal_ns = wait_for_exit(proc, 15) - start
            if proc.returncode != 0:
                raise ValueError('service did not exit successfully')
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=5)
    event = cancellation_event(log_path.read_text(), identity, kind, fixture['pieces'], fixture['payload_bytes'], piece_kib, pipeline_min_kib, blocking_read_max_kib)
    after = {path: sha(download / path) for path in before}
    record_checkpoint_evidence(directory, before, after)
    if before != after:
        raise ValueError('partial cancellation changed a payload checkpoint')
    reasons = json.loads((state / 'task-stop-reasons.json').read_text())
    if reasons.get(identity) != ('user_stopped' if mode == 'stop' else 'service_shutdown'):
        raise ValueError('durable pause/shutdown reason mismatch')
    verification = fixture_command(fixture_binary, ['verify', '--root', str(fixture_root)], directory / 'verify')
    if verification['verification_passed'] is not True:
        raise ValueError('independent verification failed')
    result = dict(schema_version=1, kind=kind, mode=mode, mib=mib, piece_kib=piece_kib, pipeline_min_kib=pipeline_min_kib, blocking_read_max_kib=blocking_read_max_kib, delay_ms=delay_ms,
                  stop_ack_ns=ack_ns, cancellation_to_terminal_ns=terminal_ns, event=event,
                  checkpoint_unchanged=True, independent_verification=True,
                  stop_poll_interval_ms=5 if mode == 'stop' else None,
                  stop_http_request_timeout_seconds=1 if mode == 'stop' else None,
                  sigterm_exit_observation='blocking wait thread; includes waiter scheduling' if mode == 'sigterm' else None,
                  scope='Stop request to observed terminal (HTTP and scheduling included); SIGTERM to blocking waiter observation of exit')
    (directory / 'result.json').write_text(json.dumps(result, indent=2) + '\n')
    return result


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--fixture-binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--kinds', nargs='+', choices=['v1', 'hybrid', 'v2'], default=['v1', 'hybrid', 'v2'])
    parser.add_argument('--modes', nargs='+', choices=['stop', 'sigterm'], default=['stop', 'sigterm'])
    parser.add_argument('--mib', type=int, default=256)
    parser.add_argument('--piece-kib', type=int, default=16)
    parser.add_argument('--pipeline-min-kib', type=int, default=1, help='expected application pipeline lower bound, not an application setting; power of two in 1..2048')
    parser.add_argument('--blocking-read-max-kib', type=int, default=16, help='expected blocking piece read upper bound, not an application setting; power of two in 1..2048')
    parser.add_argument('--delay-ms', type=int, default=50)
    parser.add_argument('--samples', type=int, default=1)
    args = parser.parse_args(argv)
    if not 1 <= args.mib <= 4096 or not 0 <= args.delay_ms <= 10000 or not 1 <= args.samples <= 10:
        parser.error('invalid size, delay or sample count')
    if not 16 <= args.piece_kib <= 16384 or args.piece_kib & (args.piece_kib - 1):
        parser.error('piece-kib must be a power of two in 16..16384')
    if not 1 <= args.pipeline_min_kib <= 2048 or args.pipeline_min_kib & (args.pipeline_min_kib - 1):
        parser.error('pipeline-min-kib must be a power of two in 1..2048')
    if not 1 <= args.blocking_read_max_kib <= 2048 or args.blocking_read_max_kib & (args.blocking_read_max_kib - 1):
        parser.error('blocking-read-max-kib must be a power of two in 1..2048')
    return args


def main(argv=None):
    args = parse_args(argv)
    args.binary = args.binary.resolve(strict=True)
    args.fixture_binary = args.fixture_binary.resolve(strict=True)
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=False)
    results = []
    metadata = dict(pipeline_min_kib=args.pipeline_min_kib, blocking_read_max_kib=args.blocking_read_max_kib, service_sha256=sha(args.binary), fixture_binary_sha256=sha(args.fixture_binary), results=results)
    try:
        for kind in args.kinds:
            for mode in args.modes:
                for number in range(args.samples):
                    results.append(sample(args.binary, args.fixture_binary, args.output / f'{kind}-{mode}-{number}',
                                          kind, mode, args.mib, args.delay_ms, args.piece_kib, args.pipeline_min_kib, args.blocking_read_max_kib))
                    (args.output / 'summary.json').write_text(json.dumps(metadata, indent=2) + '\n')
    except Exception as error:
        metadata['failure'] = str(error)
        (args.output / 'summary.json').write_text(json.dumps(metadata, indent=2) + '\n')
        raise
    print(json.dumps({'samples': len(results), 'verified': True}))


if __name__ == '__main__':
    signal.signal(signal.SIGINT, signal.default_int_handler)
    main()
