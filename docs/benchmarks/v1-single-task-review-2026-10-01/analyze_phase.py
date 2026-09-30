#!/usr/bin/env python3
"""Analyze existing v1/hybrid checkpoint events; never run a download.

Statistics retain each run and event population separately. v1 atomic fields are
sums of manifest and sidecar writes within one checkpoint storage group.
"""
import argparse
import hashlib
import importlib.util
import json
import math
from pathlib import Path
import re
import statistics

DEFAULT_RUNNER = Path('/home/user/rbittorrent/tools/download-baseline/run.py')
TARGET = 'rbittorrent::checkpoint_timing: '
ANSI = re.compile(r'\x1b\[[0-9;]*m')
FIELDS = re.compile(r'(\w+)=("(?:[^"\\]|\\.)*"|\S+)')
COUNTS = {'requests', 'groups', 'state_write_attempts', 'state_writes'}
CASE_FIELDS = ('kind', 'storage_layout', 'tasks', 'mib_per_task', 'piece_kib', 'checkpoint_timing')


def digest_bytes(raw):
    return hashlib.sha256(raw).hexdigest()


def read_json(path):
    return json.loads(path.read_text())


def summarize(values):
    if not values:
        raise ValueError('cannot summarize empty event population')
    ordered = sorted(values)
    n = len(values)
    return {
        'events': n, 'sum_us': sum(values), 'mean_us': statistics.mean(values),
        'p50_us': statistics.median(ordered),
        'p95_us': ordered[math.floor(0.95 * (n - 1))],
        'p99_us': ordered[math.floor(0.99 * (n - 1))], 'max_us': ordered[-1],
        'ordered_eighth_means_us': [
            statistics.mean(values[k*n//8:(k+1)*n//8])
            if (k+1)*n//8 > k*n//8 else None for k in range(8)
        ],
        'initial_16_event_block_means_us': [
            statistics.mean(values[a:min(a+16, n)]) for a in range(0, min(n, 128), 16)
        ],
    }


def parse_events(raw, context, runner):
    populations = {kind: [] for kind in runner.CHECKPOINT_FIELDS}
    for line_number, original in enumerate(raw.decode().splitlines(), 1):
        line = ANSI.sub('', original)
        if TARGET not in line:
            continue
        payload = line.split(TARGET, 1)[1]
        match = re.match(r'checkpoint (caller|batch|storage) timing\s', payload)
        if not match:
            raise ValueError(f'{context}:{line_number}: unknown event')
        pairs = FIELDS.findall(payload)
        if len({key for key, _ in pairs}) != len(pairs):
            raise ValueError(f'{context}:{line_number}: duplicate event fields')
        fields = {key: json.loads(value) if value.startswith('"') else value
                  for key, value in pairs}
        event = match[1]
        if fields.get('backend') != 'v1':
            raise ValueError(f'{context}:{line_number}: expected backend v1')
        if fields.get('schema') not in ('1', '2'):
            raise ValueError(f'{context}:{line_number}: unsupported schema')
        if fields.get('completed') != 'true' or fields.get('success') != 'true':
            raise ValueError(f'{context}:{line_number}: failed/incomplete event')
        record = {'line': line_number, 'task_id': fields['task_id'],
                  'event_index': len(populations[event]), 'schema': int(fields['schema'])}
        for field in runner.CHECKPOINT_FIELDS[event]:
            if event == 'batch' and record['schema'] == 1 and field == 'lock_resolve_us':
                record[field] = None
                continue
            source = ('global_lock_wait_us' if event == 'batch' and record['schema'] == 1
                      and field == 'write_lock_wait_us' else field)
            value = fields.get(source)
            if not isinstance(value, str) or not re.fullmatch(r'[0-9]+', value):
                raise ValueError(f'{context}:{line_number}: invalid {source}')
            record[field] = int(value)
        if event == 'batch':
            record['lock_scope'] = 'global' if record['schema'] == 1 else fields.get('lock_scope')
            if record['lock_scope'] not in ('resource', 'global'):
                raise ValueError(f'{context}:{line_number}: unsupported scope')
        if event == 'storage' and (record['state_write_attempts'] != 2 or record['state_writes'] != 2):
            raise ValueError(f'{context}:{line_number}: a successful v1 storage group needs two state writes')
        populations[event].append(record)
    return populations


def population_summary(records, fields):
    return {
        'events': len(records),
        'counts': {key: sum(record[key] for record in records) for key in fields if key in COUNTS},
        'phases': {
            key: None if all(record[key] is None for record in records)
            else summarize([record[key] for record in records])
            for key in fields if key not in COUNTS
        },
    }


def analyze(root, row, runner):
    directory = (root / row['artifact_directory']).resolve()
    directory.relative_to(root)
    stdout = directory / 'stdout.jsonl'
    if not stdout.exists():
        stdout = directory / 'stdout.log'
    stderr = directory / 'stderr.log'
    fixture = runner.load_fixture(stdout, row['kind'], row['tasks'], row['mib_per_task'],
                                  row['piece_kib'], row['storage_layout'], 'on')
    for key, value in fixture.items():
        if key not in row or row[key] != value:
            raise ValueError(f'{directory}: fixture field {key} differs from results')
    task_ids = {task['task_id'] for task in fixture['task_results']}
    raw = stderr.read_bytes()
    text = raw.decode()
    metrics = runner.checkpoint_metrics(text, row['kind'], task_ids)
    sessions = runner.session_metrics(text)
    for key, value in {**metrics, **sessions}.items():
        if key not in row or row[key] != value:
            raise ValueError(f'{directory}: parsed field {key} differs from results')
    if sessions['failed_sessions'] != 0 or sessions['committed_bytes'] != fixture['total_verified_bytes']:
        raise ValueError(f'{directory}: failed sessions or payload accounting')
    populations = parse_events(raw, str(stderr), runner)
    for kind, records in populations.items():
        if len(records) != metrics[f'checkpoint_{kind}_events']:
            raise ValueError(f'{directory}: duplicate parser event count mismatch')
    summarized = {kind: population_summary(records, runner.CHECKPOINT_FIELDS[kind])
                  for kind, records in populations.items()}
    per_task = {}
    for task_id in sorted(task_ids):
        per_task[task_id] = {
            kind: population_summary(selected, runner.CHECKPOINT_FIELDS[kind])
            for kind, records in populations.items()
            if (selected := [record for record in records if record['task_id'] == task_id])
        }
    return {
        'root': str(root), 'artifact_directory': row['artifact_directory'],
        'case': {key: row[key] for key in CASE_FIELDS},
        **{key: row[key] for key in ('variant', 'iteration', 'warmup', 'pair_index', 'order')},
        'stdout': str(stdout), 'stdout_sha256': digest_bytes(stdout.read_bytes()),
        'stderr': str(stderr), 'stderr_sha256': digest_bytes(raw),
        'backend': 'v1', 'schema': metrics['checkpoint_event_schema'],
        'lock_scope': metrics['checkpoint_lock_scope'],
        'download_seconds': row['download_seconds'],
        'verified_mib_per_second': row['verified_mib_per_second'],
        'session_totals': sessions,
        'populations': summarized, 'per_task_populations': per_task,
        'largest_storage_elapsed_events': sorted(populations['storage'], key=lambda r: r['elapsed_us'], reverse=True)[:8],
        'largest_storage_atomic_sync_sum_events': sorted(populations['storage'], key=lambda r: r['atomic_sync_us'], reverse=True)[:8],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('roots', type=Path, nargs='+')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--runner', type=Path, default=DEFAULT_RUNNER)
    parser.add_argument('--tasks', type=int, choices=(1, 4))
    parser.add_argument('--include-warmup', action='store_true')
    args = parser.parse_args()
    runner_path = args.runner.resolve(strict=True)
    runner_hash = digest_bytes(runner_path.read_bytes())
    spec = importlib.util.spec_from_file_location('checkpoint_validator', runner_path)
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    output = {
        'analysis_schema': 1, 'analyzer_sha256': digest_bytes(Path(__file__).read_bytes()),
        'validator': str(runner_path), 'validator_sha256': runner_hash,
        'methods': {
            'selection': {'kinds': ['v1', 'hybrid'], 'checkpoint_timing': 'on',
                          'tasks': args.tasks, 'include_warmup': args.include_warmup},
            'units': 'microseconds except explicit seconds/throughput fields',
            'quantiles': 'real individual event values within each run/population; P50 median, P95/P99 lower order statistic sorted[floor(p*(N-1))]; never quantiles of run averages',
            'atomic_population': 'each v1/hybrid storage event contains the sum of two state writes (manifest+sidecar); no individual-write or file-specific distribution is recoverable, and dividing by two is not a single-write quantile',
            'overlap': 'caller/batch/storage and atomic parent/subphases overlap; never sum populations or express concurrent task sums as wall percentages',
            'scope': 'completed checkpoint API events over entire fixture, including any timed setup/shutdown; exact APIs and metadata blob writes are not individual storage events',
            'timing': 'awaited durations include scheduling and syscall time; sync is not isolated device time; download_seconds includes runner shutdown/join',
            'order_blocks': 'event emission order; eighths and first 128 events in blocks of 16 are event-count windows, not equal wall-time windows',
            'per_task': 'group by emitted task_id; batch task_id names leader, so batches may cover other callers and per-task population counts need not balance',
            'comparison': 'keep protocol/layout/tasks/piece/size/timing groups and per-run distributions separate; on/off or different group comparisons do not estimate logging overhead',
            'validation': 'strict run.py fixture/session/checkpoint validation and every recorded metric match; additionally reject duplicate fields and require two successful state writes per storage event',
        }, 'inputs': [], 'samples': [],
    }
    for root in args.roots:
        root = root.resolve(strict=True)
        results_path = root / 'results.jsonl'
        raw = results_path.read_bytes()
        metadata_path = root / 'metadata.json'
        metadata_raw = metadata_path.read_bytes()
        rows = [json.loads(line) for line in raw.decode().splitlines() if line.strip()]
        selected = 0
        for row in rows:
            if row.get('kind') not in ('v1', 'hybrid') or row.get('checkpoint_timing') != 'on':
                continue
            if args.tasks is not None and row.get('tasks') != args.tasks:
                continue
            if row.get('warmup') and not args.include_warmup:
                continue
            if row.get('status') != 'success':
                raise ValueError(f'{root}: selected sample was not successful')
            output['samples'].append(analyze(root, row, runner))
            selected += 1
        if results_path.read_bytes() != raw or metadata_path.read_bytes() != metadata_raw:
            raise ValueError(f'{root}: input changed during analysis')
        output['inputs'].append({'root': str(root), 'results_sha256': digest_bytes(raw),
                                 'metadata_sha256': digest_bytes(metadata_raw),
                                 'selected_samples': selected, 'provenance': json.loads(metadata_raw).get('provenance')})
    if not output['samples']:
        raise ValueError('no selected successful on samples')
    if digest_bytes(runner_path.read_bytes()) != runner_hash:
        raise ValueError('validator changed during analysis')
    with args.output.open('x') as stream:
        json.dump(output, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write('\n')
    print(f'wrote {len(output["samples"])} samples to {args.output}')


if __name__ == '__main__':
    main()
