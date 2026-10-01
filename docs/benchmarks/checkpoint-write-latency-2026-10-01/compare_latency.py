#!/usr/bin/env python3
"""Compare complete single-task on checkpoint runs; reads logs, never runs downloads."""
import argparse
import hashlib
import importlib.util
import json
import math
from pathlib import Path
import statistics

HERE = Path(__file__).resolve().parent
DEFAULT_PHASE = HERE.parent / 'v1-single-task-review-2026-10-01/analyze_phase.py'
DEFAULT_RUNNER = HERE.parents[2] / 'tools/download-baseline/run.py'
SLOW_PERCENT = -5.0
CASE_FIELDS = ('kind', 'storage_layout', 'tasks', 'mib_per_task', 'piece_kib', 'checkpoint_timing')
PROCESS_FIELDS = ('cpu_user_seconds', 'cpu_system_seconds', 'cpu_average_cores',
                  'peak_rss_bytes', 'process_seconds', 'shutdown_ms')


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def unique_object(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError(f'duplicate JSON key: {key}')
        result[key] = value
    return result


def decode(raw):
    def invalid(value):
        raise ValueError(f'nonfinite JSON value: {value}')
    return json.loads(raw, object_pairs_hook=unique_object, parse_constant=invalid)


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def require(condition, message):
    if not condition:
        raise ValueError(message)


def case_key(case):
    require(set(case) == set(CASE_FIELDS), 'unexpected or missing case fields')
    require(case['kind'] in ('v1', 'hybrid') and case['storage_layout'] in ('shared', 'isolated'),
            'unsupported case')
    require(type(case['tasks']) is int and case['tasks'] == 1, 'requires tasks=1')
    require(case['checkpoint_timing'] == 'on', 'requires checkpoint_timing=on')
    for key in ('mib_per_task', 'piece_kib'):
        require(type(case[key]) is int and case[key] > 0, f'invalid {key}')
    return tuple(case[key] for key in CASE_FIELDS)


def number(value, name, positive=False):
    require(type(value) in (int, float) and math.isfinite(value)
            and (value > 0 if positive else value >= 0), f'invalid {name}')
    return value


def validate_group(metadata, rows, pair_rows):
    """Validate schedule membership too: deleting both rows must not hide a pair."""
    schedule = metadata['schedule']
    require(schedule and metadata['checkpoint_timing'] == 'on', 'empty/off schedule')
    expected = {}
    iterations = {}
    for item in schedule:
        key = case_key(item['case'])
        index = item['pair_index']
        require(type(index) is int and index >= 0 and index not in expected,
                'duplicate/invalid schedule pair_index')
        require(type(item['warmup']) is bool and type(item['iteration']) is int,
                'invalid iteration/warmup')
        require(item['order'] in (['before', 'after'], ['after', 'before']), 'invalid pair order')
        require(item['warmup'] == (item['iteration'] < 0), 'iteration/warmup mismatch')
        expected[index] = item
        selected = iterations.setdefault(key, {True: set(), False: set()})[item['warmup']]
        require(item['iteration'] not in selected, 'duplicate case iteration')
        selected.add(item['iteration'])
    for selected in iterations.values():
        for warmup, field in ((True, 'warmups_per_case_per_variant'), (False, 'formal_pairs_per_case')):
            count = metadata[field]
            require(type(count) is int and count >= (0 if warmup else 1), 'invalid repetition count')
            wanted = set(range(-count, 0) if warmup else range(count))
            require(selected[warmup] == wanted, 'missing case iteration in schedule')
    found = {}
    artifacts = set()
    for row in rows:
        key = case_key({key: row[key] for key in CASE_FIELDS})
        require(row.get('status') == 'success', 'failed sample')
        index, variant = row['pair_index'], row['variant']
        require(type(index) is int and index in expected and variant in ('before', 'after'),
                'unknown sample pair/variant')
        item = expected[index]
        require(key == case_key(item['case']), 'case mismatch')
        for field in ('iteration', 'warmup', 'order'):
            require(type(row[field]) is type(item[field]) and row[field] == item[field],
                    f'sample {field} mismatch')
        require((index, variant) not in found, 'duplicate sample row')
        require(isinstance(row['artifact_directory'], str) and row['artifact_directory'] not in artifacts,
                'duplicate/invalid artifact_directory')
        found[index, variant] = row
        artifacts.add(row['artifact_directory'])
        for field in ('download_seconds', 'verified_mib_per_second'):
            number(row[field], field, positive=True)
        for field in PROCESS_FIELDS:
            number(row[field], field)
    require(set(found) == {(index, variant) for index in expected for variant in ('before', 'after')},
            'missing paired sample')
    require([(row['pair_index'], row['variant']) for row in rows]
            == [(item['pair_index'], variant) for item in schedule for variant in item['order']],
            'results order does not match schedule')
    indexed_pairs = {}
    for pair in pair_rows:
        index = pair['pair_index']
        require(type(index) is int and index in expected and index not in indexed_pairs,
                'duplicate/unknown pair row')
        item = expected[index]
        require(case_key(pair['case']) == case_key(item['case']), 'pair case mismatch')
        for field in ('iteration', 'warmup', 'order'):
            require(type(pair[field]) is type(item[field]) and pair[field] == item[field],
                    f'pair {field} mismatch')
        before, after = found[index, 'before'], found[index, 'after']
        ratio = after['verified_mib_per_second'] / before['verified_mib_per_second']
        computed = {'before_artifact': before['artifact_directory'],
                    'after_artifact': after['artifact_directory'],
                    'before_mib_per_second': before['verified_mib_per_second'],
                    'after_mib_per_second': after['verified_mib_per_second'],
                    'throughput_after_over_before': ratio,
                    'throughput_change_percent': (ratio - 1) * 100,
                    'download_seconds_after_over_before': after['download_seconds'] / before['download_seconds']}
        for key, value in computed.items():
            require(pair[key] == value, f'pair {key} differs from recomputation')
        indexed_pairs[index] = pair
    require(set(indexed_pairs) == set(expected), 'missing pair row')
    return schedule, found, indexed_pairs


def windows(records, fields, size, phase):
    result = []
    for start in range(0, len(records), size):
        block = records[start:start + size]
        phases = {}
        for field in fields:
            if field in phase.COUNTS:
                continue
            values = [record[field] for record in block]
            phases[field] = None if all(v is None for v in values) else {
                key: value for key, value in phase.summarize(values).items()
                if key in ('events', 'sum_us', 'mean_us', 'p50_us', 'p95_us', 'max_us')}
        result.append({'start_event_ordinal': start + 1, 'end_event_ordinal': start + len(block),
                       'events': len(block), 'first_line': block[0]['line'], 'last_line': block[-1]['line'],
                       'phases': phases})
    return result


def association(populations):
    """Prove a strict one-to-one emitted sequence; never zip unrelated populations."""
    ordered = sorted(((record['line'], kind, record) for kind, records in populations.items()
                      for record in records), key=lambda item: item[0])
    task_ids = {item[2]['task_id'] for item in ordered}
    if len(task_ids) != 1 or len(ordered) % 3:
        return {'proven': False, 'reason': 'not one complete single-task triple population'}
    groups = []
    for offset in range(0, len(ordered), 3):
        triple = ordered[offset:offset + 3]
        if [item[1] for item in triple] != ['storage', 'batch', 'caller']:
            return {'proven': False, 'reason': 'event order is not adjacent storage/batch/caller'}
        storage, batch, caller = [item[2] for item in triple]
        if storage['requests'] != 1 or batch['requests'] != 1 or batch['groups'] != 1:
            return {'proven': False, 'reason': 'requests/groups do not prove one-to-one'}
        groups.append({'group_ordinal': len(groups) + 1, 'task_id': storage['task_id'],
                       'storage_line': storage['line'], 'batch_line': batch['line'],
                       'caller_line': caller['line']})
    return {'proven': True, 'basis': 'one task, adjacent storage/batch/caller, requests=groups=1',
            'groups': groups}


def analyze_sample(root, row, phase, runner, snapshots):
    sample = phase.analyze(root, row, runner)
    for kind in ('stdout', 'stderr'):
        path = Path(sample[kind])
        raw = path.read_bytes()
        require(digest(raw) == sample[kind + '_sha256'], f'{path}: changed during analysis')
        snapshots[path] = digest(raw)
    populations = phase.parse_events(Path(sample['stderr']).read_bytes(), sample['stderr'], runner)
    require(digest(Path(sample['stderr']).read_bytes()) == sample['stderr_sha256'], 'stderr changed')
    sample['event_windows'] = {
        str(size): {kind: windows(records, runner.CHECKPOINT_FIELDS[kind], size, phase)
                    for kind, records in populations.items()} for size in (16, 32)}
    sample['association'] = association(populations)
    sample['recorded_process_metrics'] = {field: row[field] for field in PROCESS_FIELDS}
    sample['session_arithmetic_residual_us'] = row['download_seconds'] * 1e6 - sum(
        sample['session_totals'][field] for field in ('checkpoint_wait_us', 'payload_io_us', 'payload_wait_us'))
    return sample


def compare_samples(before, after):
    delta = {}
    for population in before['populations']:
        delta[population] = {}
        for field, value in before['populations'][population]['phases'].items():
            newer = after['populations'][population]['phases'][field]
            delta[population][field] = None if value is None or newer is None else newer['sum_us'] - value['sum_us']
    return delta


def analyze_root(root, phase_path, runner_path):
    root = root.resolve(strict=True)
    snapshots = {path: digest(path.read_bytes()) for path in (Path(__file__), phase_path, runner_path)}
    phase = load_module('latency_phase', phase_path)
    runner = load_module('latency_runner', runner_path)
    inputs = {}
    for name in ('metadata.json', 'results.jsonl', 'pairs.jsonl'):
        path = root / name
        raw = path.read_bytes()
        snapshots[path] = digest(raw)
        inputs[name] = decode(raw) if name.endswith('.json') else [decode(line) for line in raw.splitlines() if line.strip()]
    metadata = inputs['metadata.json']
    schedule, rows, pairs = validate_group(metadata, inputs['results.jsonl'], inputs['pairs.jsonl'])
    artifact_paths = [(root / row['artifact_directory']).resolve() for row in rows.values()]
    require(len(set(artifact_paths)) == len(artifact_paths), 'artifact aliases reuse the same raw sample')
    output_pairs = []
    for item in schedule:
        index = item['pair_index']
        # Validate warmup raw artifacts too, but exclude them from formal output.
        samples = {variant: analyze_sample(root, rows[index, variant], phase, runner, snapshots)
                   for variant in ('before', 'after')}
        if item['warmup']:
            continue
        before, after = samples['before'], samples['after']
        pair = dict(pairs[index])
        pair.update(slow_pair=pair['throughput_change_percent'] <= SLOW_PERCENT,
                    phase_sum_delta_us=compare_samples(before, after), samples=samples,
                    download_delta_us=(after['download_seconds'] - before['download_seconds']) * 1e6,
                    session_arithmetic_residual_delta_us=after['session_arithmetic_residual_us'] - before['session_arithmetic_residual_us'],
                    session_sum_deltas={key: after['session_totals'][key] - value
                                        for key, value in before['session_totals'].items()},
                    recorded_process_deltas={field: after['recorded_process_metrics'][field] - before['recorded_process_metrics'][field]
                                             for field in PROCESS_FIELDS})
        output_pairs.append(pair)
    for path, expected in snapshots.items():
        require(digest(path.read_bytes()) == expected, f'{path}: changed during analysis')
    return {
        'analysis_schema': 1, 'root': str(root),
        'tools': {str(path): snapshots[path] for path in (Path(__file__), phase_path, runner_path)},
        'input_sha256': {str(path): value for path, value in snapshots.items()
                         if path not in (Path(__file__), phase_path, runner_path)},
        'source_provenance': metadata['provenance'],
        'recorded_executed_runner_sha256': metadata.get('executed_runner_sha256'),
        'recorded_compare_sha256': metadata.get('compare_sha256'),
        'source_binding': metadata.get('source_binding', 'caller-declared; not independently verified'),
        'methods': {
            'selection': 'complete scheduled group; all successful single-task v1/hybrid on pairs; validate warmups, report every formal pair',
            'slow_pair_rule': 'predefined throughput_change_percent <= -5.0; retain all other pairs',
            'delta': 'after minus before cumulative microseconds for each population/phase separately; unknown input produces null',
            'distribution': 'real individual events within each run; P50 median, P95/P99 sorted[floor(p*(N-1))]; never percentiles of run averages',
            'windows': 'all events in emission order, consecutive blocks of 16 and 32 per population; final partial block uses actual event count; not equal wall-time windows',
            'association': 'only strict single-task adjacent storage/batch/caller with requests=groups=1 proves within-run group linkage; otherwise populations remain unlinked; ordinal positions across runs do not identify the same piece or causal operation',
            'overlap': 'caller/batch/storage/atomic and atomic subphases overlap; never add parent and child or treat sums as wall-time shares',
            'atomic': 'each storage event sums manifest+sidecar writes; no per-file or single-write distribution; metadata blob I/O remains inside encode_prepare',
            'timing': 'await durations include blocking submission/queue, operation and resumption; sync is not isolated device time; download includes runner shutdown/join',
            'cpu_rss': 'reuse recorded whole-process metrics including seed/setup/validation; no remeasurement; no on/off logging overhead inference',
            'scope': 'checkpoint events cover whole fixture completed APIs; exact writes not measured',
            'residual': 'download_us minus session checkpoint_wait_us/payload_io_us/payload_wait_us; an arithmetic remainder only, not causal attribution or a measured exclusive stage. Download and session scopes differ; overlapping session sums can make it negative. Delta compares that same formula across runs',
        },
        'validated_samples': len(rows), 'formal_pairs': len(output_pairs), 'pairs': output_pairs,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--phase-analyzer', type=Path, default=DEFAULT_PHASE)
    parser.add_argument('--runner', type=Path, default=DEFAULT_RUNNER)
    args = parser.parse_args()
    require(not args.output.exists(), 'output already exists; refusing to overwrite')
    result = analyze_root(args.root, args.phase_analyzer.resolve(strict=True), args.runner.resolve(strict=True))
    with args.output.open('x') as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write('\n')
    print(f'wrote {result["formal_pairs"]} formal pairs to {args.output}')


if __name__ == '__main__':
    main()
