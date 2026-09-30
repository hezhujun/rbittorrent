#!/usr/bin/env python3
"""Compare two explicitly sourced release fixtures with balanced adjacent pairs."""
import argparse
import hashlib
import importlib.util
import itertools
import json
import math
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys

_spec = importlib.util.spec_from_file_location('download_baseline_runner', Path(__file__).with_name('run.py'))
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def source_fingerprint(source_root, binary):
    root = source_root.resolve(strict=True)
    git_root = Path(subprocess.check_output(
        ['git', 'rev-parse', '--show-toplevel'], cwd=root, text=True).strip()).resolve()
    if root != git_root:
        raise ValueError('source-root must be the Git checkout root')
    diff = runner.production_source_diff(root)
    harness = hashlib.sha256()
    for source in sorted([root / 'examples/download_baseline.rs',
                          *(root / 'examples/download_baseline').glob('*.rs')]):
        harness.update(str(source.relative_to(root)).encode() + b'\0' + source.read_bytes())
    fingerprint = {
        'source_root': str(root), 'binary': str(binary.resolve(strict=True)),
        'git_head': subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip(),
        'production_dirty': bool(diff), 'production_diff_sha256': hashlib.sha256(diff).hexdigest(),
        'binary_sha256': digest(binary), 'harness_sha256': harness.hexdigest(),
        'source_runner_sha256': digest(root / 'tools/download-baseline/run.py'),
    }
    return fingerprint, diff


def schedule(cases, warmups, repetitions):
    if repetitions <= 0 or repetitions % 2 or warmups < 0 or not cases:
        raise ValueError('formal repetitions must be positive and even; warmups nonnegative; cases nonempty')
    pair_index = 0
    for iteration in range(-warmups, repetitions):
        offset = max(iteration, 0) % len(cases)
        # Do not combine case index with iteration: case rotation could cancel
        # that parity and leave every repetition of a case in the same order.
        order = ['before', 'after'] if iteration % 2 == 0 else ['after', 'before']
        for case in cases[offset:] + cases[:offset]:
            yield {'pair_index': pair_index, 'iteration': iteration, 'warmup': iteration < 0,
                   'case': dict(case), 'order': list(order)}
            pair_index += 1


def pair_result(plan, records):
    by_variant = {row['variant']: row for row in records}
    if len(records) != 2 or set(by_variant) != {'before', 'after'}:
        raise ValueError('pair requires one successful sample per variant')
    for row in records:
        if (row['status'] != 'success' or row['iteration'] != plan['iteration']
                or row['warmup'] != plan['warmup']
                or any(row[key] != value for key, value in plan['case'].items())):
            raise ValueError('pair samples must belong to the same scheduled case and iteration')
    before = by_variant['before']; after = by_variant['after']
    ratio = after['verified_mib_per_second'] / before['verified_mib_per_second']
    return {**plan, 'before_artifact': before['artifact_directory'],
            'after_artifact': after['artifact_directory'],
            'before_mib_per_second': before['verified_mib_per_second'],
            'after_mib_per_second': after['verified_mib_per_second'],
            'throughput_after_over_before': ratio, 'throughput_change_percent': (ratio - 1) * 100,
            'download_seconds_after_over_before': after['download_seconds'] / before['download_seconds']}


def pair_summary(pairs):
    groups = {}
    for pair in pairs:
        if not pair['warmup']:
            groups.setdefault(tuple(sorted(pair['case'].items())), []).append(pair)
    output = []
    for key, rows in sorted(groups.items()):
        before = statistics.median(row['before_mib_per_second'] for row in rows)
        after = statistics.median(row['after_mib_per_second'] for row in rows)
        ratios = [row['throughput_after_over_before'] for row in rows]
        output.append({'case': dict(key), 'pairs': len(rows),
                       'orders': [row['order'] for row in rows],
                       'before_first_pairs': sum(row['order'][0] == 'before' for row in rows),
                       'after_first_pairs': sum(row['order'][0] == 'after' for row in rows),
                       'improved_pairs': sum(value > 1 for value in ratios),
                       'regressed_pairs': sum(value < 1 for value in ratios),
                       'before_throughput_median': before, 'after_throughput_median': after,
                       'ratio_of_throughput_medians': after / before,
                       'paired_ratio_median': statistics.median(ratios),
                       'paired_ratio_min': min(ratios), 'paired_ratio_max': max(ratios)})
    return output


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + '\n')


def append_json(path, value):
    with path.open('a') as stream:
        stream.write(json.dumps(value, sort_keys=True, allow_nan=False) + '\n')


def measure(binary, directory, case, timeout):
    command = [str(binary), '--kind', case['kind'], '--tasks', str(case['tasks']),
               '--mib', str(case['mib_per_task']), '--piece-kib', str(case['piece_kib']),
               '--storage-layout', case['storage_layout'], '--checkpoint-timing', case['checkpoint_timing']]
    write_json(directory / 'command.json', command)
    resources = runner.run_child(command, directory, timeout, case['checkpoint_timing'] == 'on')
    fixture = runner.load_fixture(directory / 'stdout.jsonl', case['kind'], case['tasks'],
                                  case['mib_per_task'], case['piece_kib'], case['storage_layout'],
                                  case['checkpoint_timing'])
    log = (directory / 'stderr.log').read_text()
    metrics = runner.session_metrics(log)
    metrics.update(runner.checkpoint_metrics(log, case['kind'],
        {task['task_id'] for task in fixture['task_results']}, case['checkpoint_timing'] == 'on'))
    if metrics['committed_bytes'] != fixture['total_verified_bytes']:
        raise ValueError('session committed bytes differ from independently verified bytes')
    if metrics['failed_sessions']:
        raise ValueError('failed peer sessions invalidate a clean performance sample')
    return {**fixture, **resources, **metrics}


def compare(args):
    args.output.mkdir(parents=True, exist_ok=False)
    records, pairs, provenance = [], [], {}
    active = None
    try:
        for variant in ('before', 'after'):
            fingerprint, diff = source_fingerprint(getattr(args, f'{variant}_source_root'),
                                                   getattr(args, f'{variant}_binary'))
            provenance[variant] = fingerprint
            (args.output / f'{variant}.production.diff').write_bytes(diff)
        if provenance['before']['harness_sha256'] != provenance['after']['harness_sha256']:
            raise ValueError('before/after harness sources differ; comparison requires the same fixture')
        tools = {'executed_runner_sha256': digest(Path(runner.__file__)),
                 'compare_sha256': digest(Path(__file__))}
        cases = [{'kind': kind, 'storage_layout': layout, 'tasks': tasks, 'piece_kib': piece,
                  'mib_per_task': args.mib, 'checkpoint_timing': args.checkpoint_timing}
                 for kind, layout, tasks, piece in itertools.product(
                     args.kinds, args.storage_layouts, args.tasks, args.piece_kib)]
        plans = list(schedule(cases, args.warmups, args.repetitions))
        metadata = {'schema_version': 1, 'provenance': provenance, **tools,
                    'source_binding': 'caller-declared build source; fingerprints do not independently prove a binary was built from it',
                    'platform': platform.platform(), 'machine': platform.machine(),
                    'logical_cpus': os.cpu_count(), 'python': sys.version.split()[0],
                    'rustc': subprocess.check_output(['rustc', '--version'], text=True).strip(),
                    'build_profile_required': 'release', 'checkpoint_timing': args.checkpoint_timing,
                    'rust_log': runner.TIMING_FILTER if args.checkpoint_timing == 'on' else 'info',
                    'no_color': '1', 'tokio_worker_threads_override': os.environ.get('TOKIO_WORKER_THREADS'),
                    'scratch_tmpdir': os.environ.get('TMPDIR'), 'working_directory': os.getcwd(),
                    'warmups_per_case_per_variant': args.warmups,
                    'formal_pairs_per_case': args.repetitions, 'timeout_per_sample_seconds': args.timeout,
                    'cache_policy': 'fresh payload per invocation; no OS cache eviction',
                    'cpu_rss_scope': 'whole fixture process including seed, setup, validation and cleanup',
                    'wait_scope': 'overlapping session sums; not wall-time percentages',
                    'schedule': plans, 'command': sys.argv}
        write_json(args.output / 'metadata.json', metadata)
        for plan in plans:
            pair_records = []
            for variant in plan['order']:
                name = f'{len(records):03d}-{variant}-{plan["case"]["kind"]}-{plan["case"]["storage_layout"]}-t{plan["case"]["tasks"]}-p{plan["case"]["piece_kib"]}'
                directory = args.output / name
                directory.mkdir()
                active = {**plan['case'], 'variant': variant, 'iteration': plan['iteration'],
                          'warmup': plan['warmup'], 'pair_index': plan['pair_index'],
                          'order': plan['order'], 'artifact_directory': name}
                # Fingerprints are checked outside the measured fixture interval.
                def unchanged():
                    current, _ = source_fingerprint(Path(provenance[variant]['source_root']),
                                                    Path(provenance[variant]['binary']))
                    if current != provenance[variant] or tools != {
                            'executed_runner_sha256': digest(Path(runner.__file__)),
                            'compare_sha256': digest(Path(__file__))}:
                        raise ValueError('source, binary, or measurement tool changed during comparison')
                unchanged()
                result = measure(Path(provenance[variant]['binary']), directory, plan['case'], args.timeout)
                unchanged()
                record = {**result, **active, 'status': 'success'}
                records.append(record); pair_records.append(record)
                append_json(args.output / 'results.jsonl', record)
                active = None
                print(f'{name}: {result["verified_mib_per_second"]:.2f} MiB/s', flush=True)
            pair = pair_result(plan, pair_records)
            pairs.append(pair)
            append_json(args.output / 'pairs.jsonl', pair)
        write_json(args.output / 'summary.json', {
            'status': 'success', 'samples': len(records),
            'warmup_samples': sum(row['warmup'] for row in records), 'paired_cases': pair_summary(pairs),
            'variants': {variant: runner.aggregate([row for row in records if row['variant'] == variant])
                         for variant in ('before', 'after')}})
    except BaseException as error:
        failure = {'status': 'failed', 'error_type': type(error).__name__, 'error': str(error),
                   'sample': active, 'provenance': provenance,
                   'successful_samples': len(records), 'completed_pairs': len(pairs)}
        if active is not None:
            append_json(args.output / 'results.jsonl', {**active, 'status': 'failed',
                        'error_type': type(error).__name__, 'error': str(error)})
        write_json(args.output / 'failure.json', failure)
        raise


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for variant in ('before', 'after'):
        parser.add_argument(f'--{variant}-binary', type=Path, required=True)
        parser.add_argument(f'--{variant}-source-root', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--kinds', default='v2')
    parser.add_argument('--storage-layouts', default='isolated,shared')
    parser.add_argument('--tasks', type=runner.positive_list, default=[1])
    parser.add_argument('--piece-kib', type=runner.positive_list, default=[256])
    parser.add_argument('--mib', type=int, default=256)
    parser.add_argument('--checkpoint-timing', choices=('on', 'off'), default='off')
    parser.add_argument('--warmups', type=int, default=1)
    parser.add_argument('--repetitions', type=int, default=4, help='positive even number of formal pairs per case')
    parser.add_argument('--timeout', type=float, default=300)
    args = parser.parse_args(argv)
    for name, choices in [('kinds', ('v1', 'hybrid', 'v2')), ('storage_layouts', ('isolated', 'shared'))]:
        values = getattr(args, name).split(',')
        if len(set(values)) != len(values) or any(value not in choices for value in values):
            parser.error(f'{name} must contain distinct values from {choices}')
        setattr(args, name, values)
    if (args.repetitions <= 0 or args.repetitions % 2 or args.warmups < 0 or args.mib <= 0
            or not math.isfinite(args.timeout) or args.timeout <= 0):
        parser.error('repetitions must be positive and even; warmups nonnegative; mib/timeout positive')
    if (any(tasks not in (1, 4) for tasks in args.tasks) or args.mib > 4096
            or any(piece < 16 or piece > 16384 or piece & (piece - 1) for piece in args.piece_kib)):
        parser.error('fixture requires tasks 1/4, mib <= 4096, and power-of-two piece-kib from 16 to 16384')
    if platform.system() not in ('Darwin', 'Linux') or not hasattr(os, 'wait4'):
        parser.error('resource accounting requires Darwin/Linux and os.wait4')
    return args


if __name__ == '__main__':
    runner.install_signal_handlers()
    compare(parse_args())
