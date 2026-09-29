#!/usr/bin/env python3
"""Run release download fixtures in isolated processes; no third-party packages."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import re
import signal
import statistics
import subprocess
import sys
import time

METRICS = ('accepted_bytes', 'committed_bytes', 'payload_wait_us',
           'payload_io_us', 'checkpoint_wait_us')
ANSI = re.compile(r'\x1b\[[0-9;]*m')


def session_metrics(log):
    totals = dict.fromkeys(METRICS, 0)
    count = 0
    failed = 0
    for line in log.splitlines():
        line = ANSI.sub('', line)
        if 'peer session summary' not in line:
            continue
        values = {}
        for name in METRICS:
            match = re.search(r'\b' + name + r'=(\d+)\b', line)
            if match is None:
                raise ValueError(f'incomplete session summary: missing {name}')
            values[name] = int(match.group(1))
        for name, value in values.items():
            totals[name] += value
        count += 1
        outcomes = re.findall(r'\bfailed=([^\s]+)', line)
        if len(outcomes) != 1 or outcomes[0] not in ('true', 'false'):
            raise ValueError('missing or invalid session failure outcome')
        failed += outcomes[0] == 'true'
    if not count:
        raise ValueError('no production peer session summaries captured')
    return {'sessions': count, 'failed_sessions': failed, **totals}


def positive_list(value):
    values = [int(x) for x in value.split(',')]
    if not values or any(x <= 0 for x in values) or len(set(values)) != len(values):
        raise argparse.ArgumentTypeError('expected distinct positive comma-separated integers')
    return values


def peak_rss_bytes(maxrss, system):
    # getrusage(2): bytes on Darwin; KiB on Linux. Other OSes are rejected.
    return int(maxrss) * (1 if system == 'Darwin' else 1024)


def run_child(command, directory, timeout):
    started = time.monotonic()
    with (directory / 'stdout.jsonl').open('wb') as out, (directory / 'stderr.log').open('wb') as err:
        proc = subprocess.Popen(command, stdout=out, stderr=err, start_new_session=True,
                                env={**os.environ, 'RUST_LOG': 'info', 'NO_COLOR': '1'})
        try:
            while True:
                pid, status, usage = os.wait4(proc.pid, os.WNOHANG)
                if pid:
                    proc.returncode = os.waitstatus_to_exitcode(status)
                    break
                if time.monotonic() - started > timeout:
                    raise TimeoutError(f'fixture exceeded {timeout}s: {directory}')
                time.sleep(0.02)
        except BaseException:
            # Only kill the process group created for this fixture.
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                _, status, _ = os.wait4(proc.pid, 0)
                proc.returncode = os.waitstatus_to_exitcode(status)
            except ChildProcessError:
                pass  # A signal may arrive immediately after the successful reap.
            raise
    elapsed = time.monotonic() - started
    if proc.returncode:
        raise RuntimeError(f'fixture exited {proc.returncode}; inspect {directory / "stderr.log"}')
    return {'process_seconds': elapsed, 'cpu_user_seconds': usage.ru_utime,
            'cpu_system_seconds': usage.ru_stime,
            'cpu_average_cores': (usage.ru_utime + usage.ru_stime) / elapsed,
            'peak_rss_bytes': peak_rss_bytes(usage.ru_maxrss, platform.system())}


def load_fixture(path, kind, tasks, mib, piece_kib):
    lines = path.read_text().splitlines()
    if len(lines) != 1:
        raise ValueError(f'expected exactly one JSON result: {path}')
    result = json.loads(lines[0])
    expected = {'kind': kind, 'tasks': tasks, 'mib_per_task': mib, 'piece_kib': piece_kib,
                'total_verified_bytes': tasks * mib * 1024 * 1024}
    for key, value in expected.items():
        if result.get(key) != value:
            raise ValueError(f'{path}: {key} expected {value}, got {result.get(key)}')
    for field in ('download_seconds', 'shutdown_ms'):
        value = result[field]
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise ValueError(f'invalid finite fixture timing: {field}')
    if result['download_seconds'] <= 0 or result['shutdown_ms'] < 0:
        raise ValueError('invalid fixture timing')
    rows = result.get('task_results', [])
    if len(rows) != tasks or sorted(row.get('task', -1) for row in rows) != list(range(tasks)):
        raise ValueError('missing or duplicate task validation')
    if any(row.get('verified') is not True or row.get('checkpoint_complete') is not True
           or row.get('verified_bytes') != mib * 1024 * 1024 for row in rows):
        raise ValueError('payload or checkpoint validation did not succeed for every task')
    result['verified_mib_per_second'] = result['total_verified_bytes'] / (1024 * 1024) / result['download_seconds']
    return result


def aggregate(records):
    groups = {}
    for record in records:
        if record['warmup']:
            continue
        key = (record['kind'], record['tasks'], record['piece_kib'])
        groups.setdefault(key, []).append(record)
    output = []
    fields = ('verified_mib_per_second', 'download_seconds', 'shutdown_ms',
              'process_seconds', 'cpu_user_seconds', 'cpu_system_seconds',
              'cpu_average_cores', 'peak_rss_bytes', *METRICS)
    for (kind, tasks, piece_kib), rows in sorted(groups.items()):
        item = {'kind': kind, 'tasks': tasks, 'piece_kib': piece_kib, 'samples': len(rows)}
        for field in fields:
            values = [row[field] for row in rows]
            item[field] = {'median': statistics.median(values), 'min': min(values), 'max': max(values)}
        output.append(item)
    return output


def install_signal_handlers():
    def terminate(signum, _frame):
        raise SystemExit(128 + signum)
    signal.signal(signal.SIGTERM, terminate)


def main():
    install_signal_handlers()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True, help='new result directory; must not exist')
    parser.add_argument('--kinds', default='v1,hybrid,v2')
    parser.add_argument('--tasks', type=positive_list, default=[1, 4])
    parser.add_argument('--piece-kib', type=positive_list, default=[256, 1024])
    parser.add_argument('--mib', type=int, default=32, help='payload MiB per torrent')
    parser.add_argument('--repetitions', type=int, default=3)
    parser.add_argument('--warmups', type=int, default=1)
    parser.add_argument('--timeout', type=float, default=120)
    args = parser.parse_args()
    if platform.system() not in ('Darwin', 'Linux') or not hasattr(os, 'wait4'):
        parser.error('resource accounting supports Darwin/Linux with os.wait4')
    kinds = args.kinds.split(',')
    if any(x not in ('v1', 'hybrid', 'v2') for x in kinds) or len(set(kinds)) != len(kinds):
        parser.error('kinds must be distinct v1,hybrid,v2')
    if not math.isfinite(args.timeout) or min(args.mib, args.repetitions, args.timeout) <= 0 or args.warmups < 0:
        parser.error('mib/repetitions/timeout must be positive; warmups nonnegative')
    binary = args.binary.resolve(strict=True)
    args.output.mkdir(parents=True, exist_ok=False)
    repo = Path(__file__).resolve().parents[2]
    with binary.open('rb') as stream:
        binary_hash = hashlib.file_digest(stream, 'sha256').hexdigest()
    production_diff = subprocess.check_output(
        ['git', 'diff', 'HEAD', '--', 'src', 'Cargo.toml', 'Cargo.lock'], cwd=repo)
    (args.output / 'production.diff').write_bytes(production_diff)
    harness_hash = hashlib.sha256()
    for source in sorted([repo / 'examples/download_baseline.rs',
                          *(repo / 'examples/download_baseline').glob('*.rs')]):
        harness_hash.update(str(source.relative_to(repo)).encode() + b'\0' + source.read_bytes())
    metadata = {'schema_version': 1, 'platform': platform.platform(), 'machine': platform.machine(),
                'logical_cpus': os.cpu_count(), 'python': sys.version.split()[0],
                'git_head': subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=repo, text=True).strip(),
                'binary_sha256': binary_hash,
                'runner_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                'harness_sha256': harness_hash.hexdigest(),
                'production_dirty': bool(production_diff),
                'production_diff_sha256': hashlib.sha256(production_diff).hexdigest(),
                'rustc': subprocess.check_output(['rustc', '--version'], text=True).strip(),
                'build_profile_required': 'release', 'rust_log': 'info',
                'tokio_worker_threads_override': os.environ.get('TOKIO_WORKER_THREADS'),
                'mib_per_task': args.mib, 'warmups': args.warmups, 'repetitions': args.repetitions,
                'cpu_rss_scope': 'whole fixture process including local seeds, setup, validation and cleanup',
                'wait_scope': 'session sums; overlap across sessions; not wall-time percentages',
                'cache_policy': 'fresh payload directory per invocation; no OS cache eviction',
                'command': sys.argv}
    (args.output / 'metadata.json').write_text(json.dumps(metadata, indent=2) + '\n')
    cases = [(kind, tasks, piece) for kind in kinds for tasks in args.tasks for piece in args.piece_kib]
    records = []
    try:
        for iteration in range(-args.warmups, args.repetitions):
            # Rotate deterministic case order, rather than run all repetitions of one case together.
            offset = max(iteration, 0) % len(cases)
            for kind, tasks, piece in cases[offset:] + cases[:offset]:
                name = f'{len(records):03d}-{kind}-t{tasks}-p{piece}'
                directory = args.output / name
                directory.mkdir()
                command = [str(binary), '--kind', kind, '--tasks', str(tasks), '--mib', str(args.mib),
                           '--piece-kib', str(piece)]
                resources = run_child(command, directory, args.timeout)
                result = load_fixture(directory / 'stdout.jsonl', kind, tasks, args.mib, piece)
                metrics = session_metrics((directory / 'stderr.log').read_text())
                if metrics['committed_bytes'] != result['total_verified_bytes']:
                    raise ValueError(f'{name}: session committed bytes differ from independently verified bytes')
                if metrics['failed_sessions']:
                    raise ValueError(f'{name}: failed peer sessions invalidate a clean performance sample')
                record = {**result, **resources, **metrics, 'warmup': iteration < 0,
                          'iteration': iteration, 'artifact_directory': name}
                records.append(record)
                with (args.output / 'results.jsonl').open('a') as stream:
                    stream.write(json.dumps(record, sort_keys=True) + '\n')
                print(f'{name} {"warmup" if iteration < 0 else "sample"} '
                      f'{result["verified_mib_per_second"]:.2f} MiB/s '
                      f'RSS {resources["peak_rss_bytes"] / 1048576:.1f} MiB', flush=True)
    except BaseException as error:
        (args.output / 'failure.txt').write_text(str(error) + '\n')
        raise
    summary = {'metadata': metadata, 'cases': aggregate(records)}
    (args.output / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    print(f'Results: {args.output / "summary.json"}')


if __name__ == '__main__':
    main()
