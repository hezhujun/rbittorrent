#!/usr/bin/env python3
"""Paired recovery benchmark with explicit cache preparation; prepare/run/verify are separate processes."""
from __future__ import annotations

import argparse
import ctypes
import hashlib
import itertools
import json
import math
import os
from pathlib import Path
import platform
import signal
import statistics
import stat
import subprocess
import sys
import threading
import time


def digest(path):
    sha = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            sha.update(block)
    return sha.hexdigest()


def strict_json(text):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f'duplicate JSON key: {key}')
            result[key] = value
        return result
    def invalid(value):
        raise ValueError(f'nonfinite JSON number: {value}')
    def floating(value):
        number = float(value)
        if not math.isfinite(number):
            invalid(value)
        return number
    return json.loads(text, object_pairs_hook=unique, parse_constant=invalid, parse_float=floating)


def write_json(path, value):
    Path(path).write_text(json.dumps(value, indent=2, allow_nan=False) + '\n')


def append_json(path, value):
    with Path(path).open('a') as stream:
        stream.write(json.dumps(value, sort_keys=True, allow_nan=False) + '\n')


def integer(value, name, minimum=0):
    if type(value) is not int or value < minimum or value > 2**64 - 1:
        raise ValueError(f'{name} must be an integer >= {minimum}')
    return value


def finite(value, name, minimum=0):
    if type(value) not in (int, float) or not math.isfinite(value) or value < minimum:
        raise ValueError(f'{name} must be finite and >= {minimum}')
    return value


def peak_rss_bytes(value, system):
    if system not in ('Darwin', 'Linux'):
        raise ValueError('resource accounting requires Darwin or Linux')
    return int(finite(value, 'maxrss')) * (1 if system == 'Darwin' else 1024)


def decode_wait_status(status):
    """Convert a terminal wait4 status without the Python 3.9-only helper."""
    if type(status) is not int or not 0 <= status <= 0xffff:
        raise ValueError('invalid wait4 status')
    if os.WIFEXITED(status):
        return os.WEXITSTATUS(status)
    if os.WIFSIGNALED(status):
        return -os.WTERMSIG(status)
    raise ValueError('wait4 did not return a terminal status')


def run_child(command, directory, timeout):
    """Wait in a helper thread, not polling (which would quantize short wall times)."""
    system = platform.system()
    if system not in ('Darwin', 'Linux') or not hasattr(os, 'wait4'):
        raise ValueError('os.wait4 resource accounting requires Darwin or Linux')
    finite(timeout, 'timeout', 0.001)
    directory = Path(directory)
    directory.mkdir()
    write_json(directory / 'command.json', command)
    # Avoid inherited tracing/diagnostic/service variables affecting the fixture.
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(('RUST_LOG', 'RUST_BACKTRACE', 'RBITTORRENT_', 'RUST_LIB_BACKTRACE'))}
    env['NO_COLOR'] = '1'
    result = {}; done = threading.Event()
    with (directory / 'stdout.jsonl').open('wb') as out, (directory / 'stderr.log').open('wb') as err:
        started = time.monotonic_ns()
        child = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=out, stderr=err,
                                 env=env, start_new_session=True)
        def reap():
            try:
                _, status, usage = os.wait4(child.pid, 0)
                result.update(exit_code=decode_wait_status(status), usage=usage,
                              ended_ns=time.monotonic_ns())
                child.returncode = result['exit_code']
            except BaseException as error:
                result['wait_error'] = type(error).__name__
            finally:
                done.set()
        waiter = threading.Thread(target=reap, daemon=True)
        waiter.start()
        interrupted = False
        timed_out = False
        try:
            timed_out = not done.wait(timeout)
        except BaseException:
            interrupted = True
            raise
        finally:
            if timed_out or interrupted:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                if not done.wait(10):
                    raise RuntimeError('owned process could not be reaped after SIGKILL')
            waiter.join()
            if 'usage' in result:
                usage = result['usage']
                resources = {
                    'exit_code': result['exit_code'], 'timed_out': timed_out,
                    'interrupted': interrupted,
                    'process_seconds': (result['ended_ns'] - started) / 1e9,
                    'cpu_user_seconds': usage.ru_utime, 'cpu_system_seconds': usage.ru_stime,
                    'peak_rss_bytes': peak_rss_bytes(usage.ru_maxrss, system),
                }
                write_json(directory / 'resources.json', resources)
            else:
                raise RuntimeError(f'wait4 failed: {result.get("wait_error", "unknown")}')
    return resources


def successful(resources):
    if resources['exit_code'] != 0 or resources['timed_out'] or resources['interrupted']:
        raise ValueError('child did not exit successfully; inspect its raw logs/resources')


def load_result(path, command, case, root, previous=None):
    lines = Path(path).read_text().splitlines()
    if len(lines) != 1 or not lines[0].strip():
        raise ValueError('expected exactly one JSON result')
    row = strict_json(lines[0])
    if not isinstance(row, dict):
        raise ValueError('fixture result must be an object')
    for key, expected in {'schema_version': 1, 'command': command, 'kind': case['kind'],
                          'layout': case['layout'], 'condition': case['condition'],
                          'piece_kib': case['piece_kib'], 'mib': case['mib'], 'root': str(root)}.items():
        if type(row.get(key)) is not type(expected) or row.get(key) != expected:
            raise ValueError(f'fixture {key} differs from scheduled invocation')
    integer(row.get('bytes'), 'bytes', 1)
    integer(row.get('payload_bytes'), 'payload_bytes', 1)
    pieces = integer(row.get('pieces'), 'pieces', 1)
    if row['payload_bytes'] != case['mib'] * 1024 * 1024:
        raise ValueError('fixture payload size differs from requested MiB')
    if row['payload_bytes'] > row['bytes']:
        raise ValueError('payload exceeds logical bytes')
    import re
    identity_pattern = {'v1': '[0-9a-f]{40}', 'hybrid': '[0-9a-f]{40}-[0-9a-f]{64}', 'v2': '[0-9a-f]{64}'}[case['kind']]
    if not isinstance(row.get('identity'), str) or re.fullmatch(identity_pattern, row['identity']) is None:
        raise ValueError('invalid fixture identity')
    if row.get('scope') != 'load_state_and_revalidate_with_required_persistence':
        raise ValueError('unsupported measurement scope')
    view = None if case['kind'] == 'v2' else 'file' if case['kind'] == 'v1' and case['layout'] == 'single' else 'directory'
    if 'v1_file_view' not in row or row['v1_file_view'] != view:
        raise ValueError('unexpected production file view')
    if not isinstance(row.get('source_sha256'), str) or re.fullmatch('[0-9a-f]{64}', row['source_sha256']) is None:
        raise ValueError('invalid source torrent digest')
    if row.get('verification_passed') is not True:
        raise ValueError('fixture verification failed')
    expected = row.get('expected_valid')
    if not isinstance(expected, list) or len(expected) != pieces or any(type(x) is not bool for x in expected):
        raise ValueError('invalid expected validity bitmap')
    if case['condition'] == 'complete' and not all(expected):
        raise ValueError('complete fixture contains invalid pieces')
    if case['condition'] != 'complete' and all(expected):
        raise ValueError('damaged fixture has no expected invalid pieces')
    if command == 'run':
        integer(row.get('elapsed_ns'), 'elapsed_ns', 1)
        if row.get('actual_valid') != expected or any(type(x) is not bool for x in row['actual_valid']):
            raise ValueError('recovered bits differ from expected payload')
        if row.get('checkpoint_valid', 'missing') is not None:
            raise ValueError('run must leave independent checkpoint verification to verify')
    else:
        if row.get('elapsed_ns', 'missing') is not None or row.get('actual_valid', 'missing') is not None:
            raise ValueError('prepare/verify must not claim measured scan results')
        checkpoint = row.get('checkpoint_valid')
        target = [True] * pieces if command == 'prepare' else expected
        if checkpoint != target or any(type(x) is not bool for x in checkpoint):
            raise ValueError('checkpoint bits differ from expected stage')
    if previous is not None:
        for key in ('kind', 'layout', 'condition', 'bytes', 'payload_bytes', 'pieces',
                    'identity', 'source_sha256', 'mib', 'v1_file_view', 'piece_kib', 'expected_valid', 'root'):
            if row[key] != previous[key]:
                raise ValueError(f'fixture changed between processes: {key}')
    return row


def source_fingerprint(source_root, binary):
    root = Path(source_root).resolve(strict=True)
    def git(*args):
        return subprocess.check_output(['git', *args], cwd=root)
    if Path(os.fsdecode(git('rev-parse', '--show-toplevel')).strip()).resolve() != root:
        raise ValueError('source-root must be checkout root')
    paths = ['src', 'Cargo.toml', 'Cargo.lock', 'examples/recovery_baseline.rs', 'examples/recovery_baseline']
    diff = git('diff', '--binary', 'HEAD', '--', *paths)
    files = set(filter(None, git('ls-files', '-z', '--', *paths).split(b'\0')))
    files.update(filter(None, git('ls-files', '--others', '--exclude-standard', '-z', '--', *paths).split(b'\0')))
    file_hashes = {os.fsdecode(name): digest(root / os.fsdecode(name)) for name in sorted(files)
                   if (root / os.fsdecode(name)).is_file()}
    if 'examples/recovery_baseline.rs' not in file_hashes:
        raise ValueError('source-root must contain the executed recovery harness source')
    source_sha = hashlib.sha256(json.dumps(file_hashes, sort_keys=True).encode()).hexdigest()
    return {'source_root': str(root), 'git_head': git('rev-parse', 'HEAD').decode().strip(),
            'binary': str(Path(binary).resolve(strict=True)), 'binary_sha256': digest(binary),
            'source_sha256': source_sha, 'source_files': file_hashes,
            'tracked_diff_sha256': hashlib.sha256(diff).hexdigest()}, diff



def validate_binary_provenance(comparison, provenance):
    """Different measured source bytes require independently built artifacts."""
    if comparison != 'baseline':
        return
    before = provenance['before']; after = provenance['after']
    if (before['source_sha256'] != after['source_sha256']
            and before['binary_sha256'] == after['binary_sha256']):
        raise ValueError('provenance error: baseline/current source contents differ but binary SHA256 is identical; rebuild and rebind the intended artifacts')


def schedule(cases, warmups, pairs):
    if not cases or warmups < 0 or pairs < 1:
        raise ValueError('cases/pairs required; warmups nonnegative')
    for iteration in range(-warmups, pairs):
        order = ['before', 'after'] if iteration % 2 == 0 else ['after', 'before']
        offset = max(iteration, 0) % len(cases)
        for case in cases[offset:] + cases[:offset]:
            yield {'iteration': iteration, 'warmup': iteration < 0,
                   'case': case, 'order': order}


def distribution(values):
    return {'median': statistics.median(values), 'min': min(values), 'max': max(values)}


def pair_results(plan, rows):
    by_variant = {row['variant']: row for row in rows}
    if len(rows) != 2 or set(by_variant) != {'before', 'after'}:
        raise ValueError('pair must contain both variants exactly once')
    for row in rows:
        if row['status'] != 'success' or row['case'] != plan['case'] or row['iteration'] != plan['iteration'] or row['warmup'] != plan['warmup']:
            raise ValueError('pair failed or does not belong to scheduled case/iteration')
    before = by_variant['before']; after = by_variant['after']
    ratios = {}
    for field in ('elapsed_ns', 'process_seconds', 'cpu_seconds', 'peak_rss_bytes'):
        denominator = before[field]
        ratios[field + '_after_over_before'] = after[field] / denominator if denominator > 0 else None
    return {**plan, 'before_directory': before['directory'], 'after_directory': after['directory'],
            'ratios': ratios}


def summarize(rows, pairs, planned_count):
    groups = {}
    for row in rows:
        if not row['warmup']:
            key = json.dumps(row['case'], sort_keys=True)
            groups.setdefault(key, []).append(row)
    result = []
    for key, samples in sorted(groups.items()):
        matched = [pair for pair in pairs if not pair['warmup'] and pair['case'] == json.loads(key)]
        item = {'case': json.loads(key), 'failed_samples': sum(row['status'] != 'success' for row in samples),
                'paired_samples': len(matched), 'orders': [pair['order'] for pair in matched], 'variants': {}}
        for variant in ('before', 'after'):
            valid = [row for row in samples if row['variant'] == variant and row['status'] == 'success']
            item['variants'][variant] = {'successful_samples': len(valid), **{
                field: distribution([row[field] for row in valid]) if valid else None
                for field in ('elapsed_ns', 'process_seconds', 'cpu_seconds', 'peak_rss_bytes')}}
            observed = [row.get('recovery_event') for row in valid]
            if any(value is not None for value in observed) and any(value is None for value in observed):
                raise ValueError('cannot aggregate mixed measured and unmeasured recovery phases')
            if observed and all(value is not None for value in observed):
                schemas = {value['schema'] for value in observed}
                read_modes = {value.get('read_mode') for value in observed}
                pipelines = {value.get('pipeline') for value in observed}
                if len(schemas) != 1 or len(pipelines) != 1 or len(read_modes) != 1:
                    raise ValueError('cannot aggregate mixed recovery schemas or algorithms')
                item['variants'][variant]['recovery_event'] = {
                    'schema': observed[0]['schema'], 'pipeline': observed[0].get('pipeline'),
                    'read_mode': observed[0].get('read_mode'),
                    **{field: distribution([value[field] for value in observed])
                       if all(field in value for value in observed) else None
                       for field in ('elapsed_ns', *PHASES, 'pipeline_ns', *WORK_PHASES, *HASH_FIELDS, *READ_FIELDS, *COUNTS)},
                }
            else:
                item['variants'][variant]['recovery_event'] = None
        item['paired_ratios'] = {field: distribution([pair['ratios'][field] for pair in matched])
                                if matched and all(pair['ratios'][field] is not None for pair in matched) else None
                                for field in ('elapsed_ns_after_over_before', 'process_seconds_after_over_before',
                                              'cpu_seconds_after_over_before', 'peak_rss_bytes_after_over_before')}
        result.append(item)
    return {'schema_version': 1, 'data_valid': len(rows) == planned_count and all(row['status'] == 'success' for row in rows),
            'planned_samples': planned_count, 'observed_samples': len(rows),
            'failed_samples': sum(row['status'] != 'success' for row in rows),
            'warmup_samples': sum(row['warmup'] for row in rows), 'groups': result}


PHASES = ('path_ns', 'open_ns', 'seek_ns', 'allocate_ns', 'read_ns', 'hash_ns',
          'checkpoint_ns', 'lock_wait_ns', 'state_ns', 'other_ns')
COUNTS = ('pieces_considered', 'pieces_read', 'pieces_verified', 'pieces_invalid',
          'bytes_read', 'open_attempts', 'opens', 'read_attempts', 'read_errors',
          'checkpoint_attempts', 'checkpoint_writes')
WORK_PHASES = tuple('work_' + name for name in ('path_ns', 'open_ns', 'seek_ns', 'allocate_ns', 'read_ns', 'state_ns', 'other_ns', 'hash_ns'))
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


PIPELINE_PIECE_KIB_LIMIT = 2048
TARGET = 'rbittorrent::recovery_timing'


def recovery_event(log, fixture, enabled, pipeline_min_kib=1, blocking_read_max_kib=16):
    import re
    events = []
    for raw in log.splitlines():
        line = re.sub(r'\x1b\[[0-9;]*m', '', raw)
        if TARGET not in line and 'recovery timing' not in line:
            continue
        record = strict_json(line)
        if not isinstance(record, dict) or record.get('target') != TARGET or record.get('level') != 'DEBUG':
            raise ValueError('malformed recovery event envelope')
        event = record.get('fields')
        if not isinstance(event, dict) or event.get('message') != 'recovery timing':
            raise ValueError('malformed recovery event fields')
        events.append(event)
    if not enabled:
        if events:
            raise ValueError('timing off unexpectedly emitted recovery events')
        return None
    if len(events) != 1:
        raise ValueError('timing on requires exactly one recovery event')
    event = events[0]
    schema = integer(event.get('schema'), 'schema', 1)
    if schema not in (1, 2, 3, 4):
        raise ValueError('unsupported recovery event schema')
    expected = {'backend': 'v2' if fixture['kind'] == 'v2' else 'v1',
                'task_id': fixture['identity'], 'operation': 'resume_v2' if fixture['kind'] == 'v2' else 'add_file',
                'outcome': 'ok'}
    for key, value in expected.items():
        if type(event.get(key)) is not type(value) or event.get(key) != value:
            raise ValueError(f'unsupported or unsuccessful recovery event: {key}')
    for key in ('elapsed_ns', *PHASES, *COUNTS):
        integer(event.get(key), key, 1 if key == 'elapsed_ns' else 0)
    exclusive = PHASES
    if schema >= 2:
        if type(event.get('pipeline')) is not int or event['pipeline'] not in (0, 1) or event['pipeline'] != int(pipeline_min_kib <= fixture['piece_kib'] <= PIPELINE_PIECE_KIB_LIMIT):
            raise ValueError('pipeline mode differs from declared piece-size bound')
        for key in ('pipeline_ns', *WORK_PHASES):
            integer(event.get(key), key)
        if not event['pipeline'] and any(event[key] for key in ('pipeline_ns', *WORK_PHASES)):
            raise ValueError('serial fallback must not report pipeline or worker time')
        exclusive = (*PHASES, 'pipeline_ns')
    elif any(key in event for key in ('pipeline', 'pipeline_ns', *WORK_PHASES)):
        raise ValueError('schema 1 must not silently carry pipeline timing fields')
    if schema >= 3:
        for key in HASH_FIELDS:
            integer(event.get(key), key)
        validate_hash_lifecycle(event)
    elif any(key in event for key in HASH_FIELDS):
        raise ValueError('historical schema cannot contain hash lifecycle fields')
    if schema == 4:
        for key in READ_FIELDS:
            integer(event.get(key), key)
        validate_read_lifecycle(event, fixture['piece_kib'], blocking_read_max_kib)
    elif any(key in event for key in ('read_mode', *READ_FIELDS)):
        raise ValueError('historical schema cannot contain blocking read lifecycle fields')
    if sum(event[key] for key in exclusive) != event['elapsed_ns']:
        raise ValueError('exclusive phase times do not sum to elapsed_ns')
    if event['elapsed_ns'] > fixture['elapsed_ns']:
        raise ValueError('inner recovery event exceeds outer measured recovery time')
    if event['pieces_considered'] != fixture['pieces']:
        raise ValueError('not every originally claimed piece was considered')
    if event['pieces_verified'] != sum(fixture['expected_valid']):
        raise ValueError('verified event count differs from independently expected bitmap')
    if event['pieces_considered'] != event['pieces_verified'] + event['pieces_invalid']:
        raise ValueError('piece counts do not conserve considered inventory')
    if not event['pieces_verified'] <= event['pieces_read'] <= event['pieces_considered']:
        raise ValueError('read/verified piece counts inconsistent')
    for child, parent in [('opens', 'open_attempts'), ('read_errors', 'read_attempts'),
                          ('checkpoint_writes', 'checkpoint_attempts')]:
        if event[child] > event[parent]:
            raise ValueError(f'{child} exceeds {parent}')
    if event['bytes_read'] > fixture['payload_bytes']:
        raise ValueError('read bytes exceed one scan of physical payload')
    return event


CACHE_CONDITIONS = {'warm': 'warm_after_fresh_prepare',
                    'cold': 'cold_client_page_cache_after_fadvise'}
CACHE_METHOD = 'fsync+posix_fadvise_dontneed+mincore'


def cache_payloads(fixture, manifest):
    """Only deterministic harness paths, never arbitrary manifest paths."""
    import re
    for key in ('root', 'kind', 'layout', 'condition', 'mib', 'piece_kib', 'identity', 'source_sha256', 'expected_valid'):
        if manifest.get(key) != fixture[key]:
            raise ValueError('cache manifest differs from prepared fixture')
    count = 1 if fixture['layout'] == 'single' else 2
    payloads = manifest.get('payloads')
    if not isinstance(payloads, list) or len(payloads) != count:
        raise ValueError('cache payload count differs')
    lengths = [fixture['payload_bytes']] if count == 1 else [fixture['payload_bytes'] // 2 + 123, fixture['payload_bytes'] - (fixture['payload_bytes'] // 2 + 123)]
    expected = []
    for index, payload in enumerate(payloads):
        base = 'download' if fixture['kind'] == 'v2' or fixture['kind'] == 'v1' and fixture['layout'] == 'single' else 'download/bundle'
        relative = f'{base}/file-{index}.bin'
        missing = fixture['condition'] == 'missing' and index == 0
        if payload.get('relative_path') != relative or type(payload.get('length')) is not int or payload['length'] != lengths[index]:
            raise ValueError('cache payload path/length outside fixed whitelist')
        sha = payload.get('sha256')
        valid_sha = sha is None if missing else isinstance(sha, str) and re.fullmatch('[0-9a-f]{64}', sha) is not None
        if not valid_sha:
            raise ValueError('cache payload SHA declaration differs')
        expected.append(dict(relative_path=relative, length=lengths[index], sha256=sha, missing=missing))
    return expected


class LinuxCacheProbe:
    """Non-faulting mincore observations; no reads/writes through the mapping."""
    def __init__(self):
        if platform.system() != 'Linux' or ctypes.sizeof(ctypes.c_void_p) != 8 or ctypes.sizeof(ctypes.c_long) != 8:
            raise ValueError('cold cache requires 64-bit Linux')
        if not hasattr(os, 'posix_fadvise') or not hasattr(os, 'POSIX_FADV_DONTNEED'):
            raise ValueError('cold cache requires posix_fadvise DONTNEED')
        self.page_size = os.sysconf('SC_PAGE_SIZE')
        self.libc = ctypes.CDLL(None, use_errno=True)
        self.libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_long]
        self.libc.mmap.restype = ctypes.c_void_p
        self.libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.POINTER(ctypes.c_ubyte)]
        self.libc.mincore.restype = ctypes.c_int
        self.libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
        self.libc.munmap.restype = ctypes.c_int

    def snapshot(self, fd, length):
        pages = (length + self.page_size - 1) // self.page_size
        # PROT_NONE, MAP_SHARED: mapping and mincore never fault payload pages in.
        address = self.libc.mmap(None, length, 0, 1, fd, 0)
        if address == ctypes.c_void_p(-1).value:
            raise OSError(ctypes.get_errno(), 'payload mmap failed')
        try:
            vector = (ctypes.c_ubyte * pages)()
            if self.libc.mincore(address, length, vector) != 0:
                raise OSError(ctypes.get_errno(), 'payload mincore failed')
            observed = time.monotonic_ns()
            return dict(total_pages=pages, resident_pages=sum(value & 1 for value in vector),
                        observed_monotonic_ns=observed)
        finally:
            if self.libc.munmap(address, length) != 0:
                raise OSError(ctypes.get_errno(), 'payload munmap failed')

    def evict(self, fd, length):
        os.posix_fadvise(fd, 0, length, os.POSIX_FADV_DONTNEED)


def payload_stat(info):
    return dict(dev=info.st_dev, ino=info.st_ino, size=info.st_size, nlink=info.st_nlink,
                uid=info.st_uid, mtime_ns=info.st_mtime_ns, ctime_ns=info.st_ctime_ns)


def open_cache_payload(root, relative, length):
    # Walk directory descriptors without following any intermediate symlink.
    parent = os.open(str(root), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parts = Path(relative).parts
        for part in parts[:-1]:
            next_parent = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
            os.close(parent)
            parent = next_parent
        fd = os.open(parts[-1], os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    finally:
        os.close(parent)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size != length or info.st_uid != os.geteuid() or info.st_nlink != 1:
            raise ValueError('cold cache requires owned, unshared regular payload of declared length')
        if (root / relative).resolve(strict=True) != root / relative or payload_stat((root / relative).lstat()) != payload_stat(info):
            raise ValueError('payload changed while opening cold cache descriptor')
        return fd, payload_stat(info)
    except BaseException:
        os.close(fd)
        raise


def prepare_cold_cache(directory, fixture):
    """Called only after a fresh successful prepare; failure never starts run."""
    root = directory / 'fixture'
    output = directory / 'cache-preparation.json'
    receipt = dict(schema_version=1, mode='cold', method=CACHE_METHOD, status='preparing',
                   fixture_root=str(root), source_sha256=fixture['source_sha256'],
                   started_monotonic_ns=time.monotonic_ns(), completed_monotonic_ns=None,
                   fixture_manifest_sha256=None, page_size=None, payloads=[])
    descriptors = []
    try:
        if not directory.is_absolute() or directory.resolve(strict=True) != directory or root.resolve(strict=True) != root:
            raise ValueError('cold cache requires canonical fresh fixture directories')
        probe = LinuxCacheProbe()
        receipt['page_size'] = probe.page_size
        manifest_path = root / 'fixture.json'
        if manifest_path.resolve(strict=True) != manifest_path or not stat.S_ISREG(manifest_path.lstat().st_mode):
            raise ValueError('cold cache requires canonical fixture manifest')
        manifest = strict_json(manifest_path.read_text())
        receipt['fixture_manifest_sha256'] = digest(manifest_path)
        if (root / 'source.torrent').resolve(strict=True) != root / 'source.torrent' or digest(root / 'source.torrent') != fixture['source_sha256']:
            raise ValueError('cold cache metainfo differs')
        for payload in cache_payloads(fixture, manifest):
            item = dict(payload, stat=None, before=None, after=None, advice_length=None,
                        fsync_completed_monotonic_ns=None, advice_completed_monotonic_ns=None)
            receipt['payloads'].append(item)
            path = root / payload['relative_path']
            if payload['missing']:
                if path.exists() or path.is_symlink() or path.parent.resolve(strict=True) != path.parent:
                    raise ValueError('missing cache payload unexpectedly exists or has unsafe parent')
                continue
            fd, info = open_cache_payload(root, payload['relative_path'], payload['length'])
            descriptors.append((fd, item))
            item['stat'] = info
        # Validate/open the whole set before flushing anything; snapshot without reads.
        for fd, item in descriptors:
            item['before'] = probe.snapshot(fd, item['length'])
            os.fsync(fd)
            item['fsync_completed_monotonic_ns'] = time.monotonic_ns()
            item['advice_length'] = ((item['length'] + probe.page_size - 1) // probe.page_size) * probe.page_size
            probe.evict(fd, item['advice_length'])
            item['advice_completed_monotonic_ns'] = time.monotonic_ns()
        # Check every file after all evictions, close descriptors, then launch run.
        for fd, item in descriptors:
            item['after'] = probe.snapshot(fd, item['length'])
            if payload_stat(os.fstat(fd)) != item['stat'] or payload_stat((root / item['relative_path']).lstat()) != item['stat']:
                raise ValueError('payload changed during cold cache preparation')
        if any(item['after']['resident_pages'] != 0 for _, item in descriptors):
            raise ValueError('cold cache rejected: payload pages remain resident')
        receipt['status'] = 'complete'
    except BaseException as error:
        receipt['status'] = 'failed'
        receipt['error'] = str(error)
        raise
    finally:
        for fd, _ in descriptors:
            os.close(fd)
        receipt['completed_monotonic_ns'] = time.monotonic_ns()
        write_json(output, receipt)
    return digest(output)


def measure(binary, directory, case, timing, timeout, pipeline_min_kib=1, blocking_read_max_kib=16, cache_mode="warm"):
    if cache_mode not in CACHE_CONDITIONS:
        raise ValueError('unsupported cache mode')
    root = directory / 'fixture'
    prepare = [str(binary), 'prepare', '--root', str(root)]
    for name in ('kind', 'layout', 'condition', 'mib', 'piece_kib'):
        prepare.extend(['--' + name.replace('_', '-'), str(case[name])])
    successful(run_child(prepare, directory / 'prepare', timeout))
    fixture = load_result(directory / 'prepare/stdout.jsonl', 'prepare', case, root)
    recovery_event((directory / 'prepare/stderr.log').read_text(), fixture, False)
    cache = {'cache_mode': cache_mode, 'cache_preparation_sha256': None, 'cache_run_requested_monotonic_ns': None}
    if cache_mode == 'cold':
        cache['cache_preparation_sha256'] = prepare_cold_cache(directory, fixture)
        cache['cache_run_requested_monotonic_ns'] = time.monotonic_ns()
    resources = run_child([str(binary), 'run', '--root', str(root), '--timing', timing],
                          directory / 'run', timeout)
    successful(resources)
    result = load_result(directory / 'run/stdout.jsonl', 'run', case, root, fixture)
    event = recovery_event((directory / 'run/stderr.log').read_text(), result, timing == 'on', pipeline_min_kib, blocking_read_max_kib)
    successful(run_child([str(binary), 'verify', '--root', str(root)], directory / 'verify', timeout))
    verified = load_result(directory / 'verify/stdout.jsonl', 'verify', case, root, fixture)
    recovery_event((directory / 'verify/stderr.log').read_text(), verified, False)
    return {**resources, **cache, 'elapsed_ns': result['elapsed_ns'],
            'cpu_seconds': resources['cpu_user_seconds'] + resources['cpu_system_seconds'],
            'fixture': result, 'recovery_event': event, 'independent_verification_passed': True}



def payload_discard_plan(row):
    """Validate a generated successful fixture; never accept arbitrary delete paths."""
    import re
    import stat
    if row['status'] != 'success' or row.get('independent_verification_passed') is not True:
        raise ValueError('only independently verified successful samples may discard payload')
    directory = Path(row['directory'])
    root = directory / 'fixture'
    if not directory.is_absolute() or directory.resolve(strict=True) != directory or root.resolve(strict=True) != root:
        raise ValueError('discard requires canonical sample and fixture directories')
    fixture = load_result(directory / 'prepare/stdout.jsonl', 'prepare', row['case'], root)
    measured = load_result(directory / 'run/stdout.jsonl', 'run', row['case'], root, fixture)
    verified = load_result(directory / 'verify/stdout.jsonl', 'verify', row['case'], root, fixture)
    if measured != row['fixture'] or verified['verification_passed'] is not True:
        raise ValueError('discard evidence differs from successful sample')
    for command in ('prepare', 'run', 'verify'):
        successful(strict_json((directory / command / 'resources.json').read_text()))
    manifest = strict_json((root / 'fixture.json').read_text())
    for key in ('root', 'kind', 'layout', 'condition', 'mib', 'piece_kib', 'identity', 'source_sha256', 'expected_valid'):
        if manifest.get(key) != fixture[key]:
            raise ValueError('discard manifest differs from verified fixture')
    if digest(root / 'source.torrent') != fixture['source_sha256']:
        raise ValueError('discard source metainfo digest changed')
    count = 1 if fixture['layout'] == 'single' else 2
    payloads = manifest.get('payloads')
    if not isinstance(payloads, list) or len(payloads) != count:
        raise ValueError('discard requires expected physical payload count')
    lengths = [fixture['payload_bytes']] if count == 1 else [fixture['payload_bytes'] // 2 + 123, fixture['payload_bytes'] - (fixture['payload_bytes'] // 2 + 123)]
    planned = []
    for index, payload in enumerate(payloads):
        base = 'download' if fixture['kind'] == 'v2' or fixture['kind'] == 'v1' and fixture['layout'] == 'single' else 'download/bundle'
        relative = f'{base}/file-{index}.bin'
        if payload.get('relative_path') != relative or type(payload.get('length')) is not int or payload['length'] != lengths[index]:
            raise ValueError('discard payload path/length is outside fixed fixture whitelist')
        path = root / relative
        missing = fixture['condition'] == 'missing' and index == 0
        if missing:
            if payload.get('sha256') is not None or path.exists() or path.is_symlink():
                raise ValueError('missing fixture payload unexpectedly exists')
        else:
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or path.resolve(strict=True) != path or info.st_size != payload['length']:
                raise ValueError('discard requires a canonical regular payload of verified length')
            if not isinstance(payload.get('sha256'), str) or re.fullmatch('[0-9a-f]{64}', payload['sha256']) is None:
                raise ValueError('discard requires independently verified payload SHA')
        planned.append({'relative_path': relative, 'length': payload['length'],
                        'sha256': payload['sha256'], 'action': 'already_missing' if missing else 'unlink'})
    payload_paths = {item['relative_path'] for item in planned}
    evidence = {}
    for path in sorted(root.rglob('*')):
        if path.is_symlink() or not (path.is_dir() or path.is_file()):
            raise ValueError('discard fixture tree contains a symlink or special file')
        if path.is_file() and str(path.relative_to(root)) not in payload_paths:
            evidence[str(path.relative_to(directory))] = digest(path)
    for command in ('prepare', 'run', 'verify'):
        for path in sorted((directory / command).iterdir()):
            if path.is_file():
                evidence[str(path.relative_to(directory))] = digest(path)
    if row.get('cache_mode') == 'cold':
        cache_path = directory / 'cache-preparation.json'
        if cache_path.resolve(strict=True) != cache_path or digest(cache_path) != row['cache_preparation_sha256']:
            raise ValueError('cache preparation evidence changed before cleanup')
        evidence['cache-preparation.json'] = digest(cache_path)
    return {'schema_version': 1, 'sample_directory': str(directory), 'fixture_root': str(root),
            'payload_sha_source': 'fixture declaration confirmed by successful independent verify process; not rehashed during deletion',
            'status': 'planned', 'payloads': planned, 'retained_evidence_sha256': evidence}


def discard_verified_payload(plan):
    import stat
    directory = Path(plan['sample_directory'])
    root = Path(plan['fixture_root'])
    output = directory / 'payload-retention.json'
    write_json(output, plan)
    deleted = []
    try:
        for payload in plan['payloads']:
            if payload['action'] == 'unlink':
                path = root / payload['relative_path']
                # Recheck at the actual unlink boundary; never follow a symlink.
                if root.resolve(strict=True) != root or path.resolve(strict=True) != path or not stat.S_ISREG(path.lstat().st_mode) or path.stat().st_size != payload['length']:
                    raise ValueError('payload changed after discard planning')
                path.unlink()
                deleted.append(payload['relative_path'])
                write_json(output, {**plan, 'status': 'deleting', 'deleted': deleted})
        write_json(output, {**plan, 'status': 'complete', 'deleted': deleted})
    except BaseException:
        write_json(output, {**plan, 'status': 'failed', 'deleted': deleted})
        raise

def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--source-root', required=True, type=Path)
    parser.add_argument('--baseline-binary', type=Path)
    parser.add_argument('--baseline-source-root', type=Path)
    parser.add_argument('--cache-mode', choices=('warm', 'cold'), default='warm', help='cold: Linux owned-payload fsync/fadvise and zero-resident mincore before run; not server/device cache')
    parser.add_argument('--comparison', choices=('timing', 'baseline'), default='timing')
    parser.add_argument('--output', required=True, type=Path, help='new directory; every sample prepares a fresh fixture')
    parser.add_argument('--discard-verified-payload', action='store_true', help='after a successful complete pair, unlink only verified fixture payload files; retain both fixtures on measurement or verification failure')
    parser.add_argument('--kinds', nargs='+', choices=('v1', 'hybrid', 'v2'), default=['v1', 'hybrid', 'v2'])
    parser.add_argument('--layouts', nargs='+', choices=('single', 'multi'), default=['single', 'multi'])
    parser.add_argument('--conditions', nargs='+', choices=('complete', 'corrupt', 'missing'), default=['complete', 'corrupt'])
    parser.add_argument('--mib', type=int, default=64)
    parser.add_argument('--piece-kib', type=int, default=256)
    parser.add_argument('--pipeline-min-kib', type=int, default=1, help='expected application pipeline lower bound, not an application setting; power of two in 1..2048')
    parser.add_argument('--blocking-read-max-kib', type=int, default=16, help='expected blocking piece read upper bound, not an application setting; power of two in 1..2048')
    parser.add_argument('--pairs', type=int, default=4)
    parser.add_argument('--warmup-pairs', type=int, default=1)
    parser.add_argument('--timeout', type=float, default=120)
    args = parser.parse_args(argv)
    if platform.system() not in ('Darwin', 'Linux') or not hasattr(os, 'wait4'):
        parser.error('only Darwin/Linux os.wait4 resource accounting is supported')
    if args.cache_mode == 'cold' and platform.system() != 'Linux':
        parser.error('cold cache requires Linux')
    if not 1 <= args.mib <= 4096 or not 16 <= args.piece_kib <= 16384 or args.piece_kib & (args.piece_kib - 1):
        parser.error('mib must be 1..4096; piece-kib a power of two in 16..16384')
    if not 1 <= args.pipeline_min_kib <= PIPELINE_PIECE_KIB_LIMIT or args.pipeline_min_kib & (args.pipeline_min_kib - 1):
        parser.error('pipeline-min-kib must be a power of two in 1..2048')
    if not 1 <= args.blocking_read_max_kib <= 2048 or args.blocking_read_max_kib & (args.blocking_read_max_kib - 1):
        parser.error('blocking-read-max-kib must be a power of two in 1..2048')
    if args.pairs < 1 or args.warmup_pairs < 0 or not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error('pairs/timeout must be positive; warmup-pairs nonnegative')
    if any(len(values) != len(set(values)) for values in (args.kinds, args.layouts, args.conditions)):
        parser.error('case dimensions must not contain duplicate values')
    if args.comparison == 'baseline' and (args.baseline_binary is None or args.baseline_source_root is None):
        parser.error('baseline comparison requires baseline-binary and baseline-source-root')
    if args.comparison == 'timing' and (args.baseline_binary is not None or args.baseline_source_root is not None):
        parser.error('timing comparison uses one binary; omit baseline arguments')
    return args


def main(argv=None):
    args = parse_args(argv)
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    binary = args.binary.resolve(strict=True)
    variants = {'after': {'binary': binary, 'source_root': args.source_root, 'timing': 'on' if args.comparison == 'timing' else 'off'},
                'before': {'binary': binary if args.comparison == 'timing' else args.baseline_binary.resolve(strict=True),
                           'source_root': args.source_root if args.comparison == 'timing' else args.baseline_source_root, 'timing': 'off'}}
    cases = [{'kind': kind, 'layout': layout, 'condition': condition, 'mib': args.mib, 'piece_kib': args.piece_kib}
             for kind, layout, condition in itertools.product(args.kinds, args.layouts, args.conditions)]
    plans = [{**entry, 'pair_index': index} for index, entry in enumerate(schedule(cases, args.warmup_pairs, args.pairs))]
    provenance = {}
    for name, variant in variants.items():
        fingerprint, diff = source_fingerprint(variant['source_root'], variant['binary'])
        provenance[name] = fingerprint
        (output / f'{name}-source.diff').write_bytes(diff)
    try:
        validate_binary_provenance(args.comparison, provenance)
    except ValueError as error:
        write_json(output / 'failure.json', {'reason': str(error), 'provenance': provenance})
        raise
    # A recovery-only library comparison requires the same fixture and validation code.
    harness = lambda proof: {key: value for key, value in proof['source_files'].items() if key.startswith('examples/recovery_baseline')}
    if harness(provenance['before']) != harness(provenance['after']):
        write_json(output / 'failure.json', {'reason': 'fixture harness differs between variants', 'provenance': provenance})
        raise ValueError('fixture harness differs between variants')
    runner_hash = digest(__file__)
    metadata = {'schema_version': 1, 'comparison': args.comparison, 'cache_mode': args.cache_mode, 'cache_condition': CACHE_CONDITIONS[args.cache_mode],
                'platform': platform.platform(), 'system': platform.system(), 'machine': platform.machine(),
                'python': sys.version, 'runner_sha256': runner_hash, 'provenance': provenance,
                'variants': {key: value['timing'] for key, value in variants.items()},
                'formal_order_balanced_per_case': args.pairs % 2 == 0,
                'timeout_seconds': args.timeout, 'pipeline_min_kib': args.pipeline_min_kib, 'blocking_read_max_kib': args.blocking_read_max_kib, 'discard_verified_payload': args.discard_verified_payload, 'schedule': plans}
    write_json(output / 'metadata.json', metadata)
    rows = []; pairs = []
    completed = False
    def verify_fingerprint(name):
        observed, _ = source_fingerprint(variants[name]['source_root'], variants[name]['binary'])
        if observed != provenance[name] or digest(__file__) != runner_hash:
            raise RuntimeError('source, binary or executed runner changed during fixed measurement')
    try:
        for plan in plans:
            pair_rows = []
            for ordinal, variant in enumerate(plan['order']):
                directory = output / f'{plan["pair_index"]:04d}-{ordinal}-{variant}'
                directory.mkdir()
                row = {**plan, 'variant': variant, 'timing': variants[variant]['timing'],
                       'directory': str(directory), 'status': 'failed'}
                try:
                    verify_fingerprint(variant)
                    row.update(measure(variants[variant]['binary'], directory, plan['case'], variants[variant]['timing'], args.timeout, args.pipeline_min_kib, args.blocking_read_max_kib, args.cache_mode))
                    row['status'] = 'success'
                except Exception as error:
                    row['error'] = str(error)
                except BaseException:
                    row['status'] = 'cancelled'
                    raise
                finally:
                    rows.append(row); pair_rows.append(row)
                    write_json(directory / 'result.json', row)
                    append_json(output / 'results.jsonl', row)
                verify_fingerprint(variant)
            if all(row['status'] == 'success' for row in pair_rows):
                # Independent roots differ; the deterministic source torrent must not.
                keys = ('identity', 'source_sha256', 'bytes', 'payload_bytes', 'pieces', 'expected_valid', 'v1_file_view')
                if any(pair_rows[0]['fixture'][key] != pair_rows[1]['fixture'][key] for key in keys):
                    raise ValueError('paired deterministic fixtures differ')
                pair = pair_results(plan, pair_rows)
                pairs.append(pair); append_json(output / 'pairs.jsonl', pair)
                if args.discard_verified_payload:
                    # Validate both plans before deleting anything in either sample.
                    cleanup = [payload_discard_plan(row) for row in pair_rows]
                    for discard in cleanup:
                        discard_verified_payload(discard)
        completed = True
    except BaseException as error:
        write_json(output / 'failure.json', {'type': type(error).__name__, 'message': str(error)})
        raise
    finally:
        summary = summarize(rows, pairs, len(plans) * 2)
        summary['completed'] = completed
        summary['data_valid'] = summary['data_valid'] and completed and len(pairs) == len(plans) and not (output / 'failure.json').exists()
        write_json(output / 'summary.json', summary)
    if not summary['data_valid']:
        return 1
    return 0


if __name__ == '__main__':
    def terminate(signum, _frame):
        raise SystemExit(128 + signum)
    signal.signal(signal.SIGINT, signal.default_int_handler)
    signal.signal(signal.SIGTERM, terminate)
    try:
        sys.exit(main())
    except Exception as error:
        print(f'recovery benchmark failed: {error}', file=sys.stderr)
        sys.exit(1)
