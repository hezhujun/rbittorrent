#!/usr/bin/env python3
"""Read-only final audit; does not run fixtures or build code."""
import argparse
import hashlib
import importlib.util
import itertools
import json
import math
from pathlib import Path
import statistics
import subprocess

REPO = Path('/home/user/rbittorrent')
PLAN_PATH = Path('/tmp/rb-write-latency-plan-20261001.json')
FROZEN_PLAN_SHA = '9f835c2ef994a9b550b6f30ddf5d24d80ffacd44c1f41e6747857b9d9bb150f4'
INPUTS = {}
CASE_FIELDS = ('kind', 'storage_layout', 'tasks', 'piece_kib', 'mib_per_task', 'checkpoint_timing')
AGGREGATE_KEY = ('kind', 'storage_layout', 'checkpoint_timing', 'checkpoint_event_schema', 'checkpoint_lock_scope', 'tasks', 'piece_kib')
BASE_METRICS = ('verified_mib_per_second', 'download_seconds', 'shutdown_ms', 'process_seconds', 'cpu_user_seconds', 'cpu_system_seconds', 'cpu_average_cores', 'peak_rss_bytes')


def require(value, reason):
    if not value:
        raise AssertionError(reason)


def sha(path):
    path = path.resolve(strict=True)
    with path.open('rb') as stream:
        value = hashlib.file_digest(stream, 'sha256').hexdigest()
    record = {'sha256': value, 'bytes': path.stat().st_size}
    key = str(path)
    require(key not in INPUTS or INPUTS[key] == record, 'input changed during audit: ' + key)
    INPUTS[key] = record
    return value


def read_json(path):
    sha(path)
    return json.loads(path.read_text())


def read_rows(path):
    sha(path)
    return [json.loads(line) for line in path.read_text().splitlines()]


def close(a, b):
    return math.isclose(a, b, rel_tol=1e-12, abs_tol=1e-12)


def case(row):
    return tuple(row[key] for key in CASE_FIELDS)


def source_provenance(expected, validator):
    root = Path(expected['source_root'])
    require(subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip() == expected['git_head'], 'source HEAD changed')
    diff = validator.production_source_diff(root)
    require(bool(diff) == expected['production_dirty'], 'production cleanliness differs')
    require(hashlib.sha256(diff).hexdigest() == expected['production_diff_sha256'], 'production diff differs')
    require(sha(Path(expected['binary'])) == expected['binary_sha256'], 'binary binding differs')
    require(sha(root / 'tools/download-baseline/run.py') == expected['source_runner_sha256'], 'source runner binding differs')
    harness = hashlib.sha256()
    for path in sorted([root / 'examples/download_baseline.rs', *(root / 'examples/download_baseline').glob('*.rs')]):
        sha(path)
        harness.update(str(path.relative_to(root)).encode() + b'\0' + path.read_bytes())
    require(harness.hexdigest() == expected['harness_sha256'], 'harness binding differs')
    return diff


def verify_variant_summary(saved, records, metric_names):
    # Independent recomputation. Never call run.aggregate or compare.pair_summary.
    groups = {}
    for row in records:
        if not row['warmup']:
            key = tuple(row[field] for field in AGGREGATE_KEY)
            groups.setdefault(key, []).append(row)
    require(len(saved) == len(groups), 'variant summary has missing/extra groups')
    seen = set()
    for item in saved:
        key = tuple(item[field] for field in AGGREGATE_KEY)
        require(key in groups and key not in seen, 'variant summary group identity')
        seen.add(key); samples = groups[key]
        require(item['samples'] == len(samples), 'variant summary sample count')
        require(set(item) == set(AGGREGATE_KEY) | {'samples'} | set(metric_names), 'variant summary fields differ')
        for field in metric_names:
            values = [sample[field] for sample in samples]
            if all(value is None for value in values):
                require(item[field] is None, 'null timing became numeric: ' + field)
            else:
                require(all(value is not None for value in values), 'mixed null/numeric metric: ' + field)
                expected = {'median': statistics.median(values), 'min': min(values), 'max': max(values)}
                require(item[field] == expected, 'independent variant aggregate differs: ' + field)


def audit_group(group, frozen, validator):
    name = group['name']; root = Path(group['output'])
    require(not (root / 'failure.json').exists(), name + ': failure artifact exists')
    metadata = read_json(root / 'metadata.json')
    summary = read_json(root / 'summary.json')
    rows = read_rows(root / 'results.jsonl'); pairs = read_rows(root / 'pairs.jsonl')
    require(metadata['schema_version'] == 1 and summary['status'] == 'success', name + ': schema/status')
    require(metadata['provenance'] == frozen['provenance'], name + ': source declaration differs from frozen plan')
    require(metadata['executed_runner_sha256'] == frozen['tools']['run.py'] and metadata['compare_sha256'] == frozen['tools']['compare.py'], name + ': executed tool declaration')
    require(metadata['checkpoint_timing'] == group['checkpoint_timing'], name + ': timing mode')
    require(metadata['rust_log'] == (validator.TIMING_FILTER if name == 'on' else 'info') and metadata['no_color'] == '1', name + ': log environment')
    require(metadata['warmups_per_case_per_variant'] == group['warmups_per_case_per_variant'] and metadata['formal_pairs_per_case'] == group['formal_pairs_per_case'], name + ': repetition configuration')
    for variant, expected in frozen['provenance'].items():
        actual_diff = source_provenance(expected, validator)
        path = root / (variant + '.production.diff'); sha(path)
        require(path.read_bytes() == actual_diff, name + ': archived production diff')
    require(len(rows) == group['expected_runs'], name + ': sample count')
    require(len(set(row['artifact_directory'] for row in rows)) == len(rows), name + ': repeated artifact')
    require({p.name for p in root.iterdir() if p.is_dir()} == {row['artifact_directory'] for row in rows}, name + ': extra/missing sample directories')
    bytes_verified = 0; event_counts = []
    for row in rows:
        context = name + '/' + row['artifact_directory']; directory = root / row['artifact_directory']
        require(row['status'] == 'success', context + ': failed sample')
        stdout = directory / 'stdout.jsonl'; stderr = directory / 'stderr.log'; sha(stdout); sha(stderr)
        raw = validator.load_fixture(stdout, row['kind'], row['tasks'], row['mib_per_task'], row['piece_kib'], row['storage_layout'], row['checkpoint_timing'])
        log = stderr.read_text(); metrics = validator.session_metrics(log)
        metrics.update(validator.checkpoint_metrics(log, row['kind'], {item['task_id'] for item in raw['task_results']}, name == 'on'))
        for key, value in {**raw, **metrics}.items():
            require(row[key] == value, context + ': raw metric mismatch ' + key)
        require(row['failed_sessions'] == 0 and row['accepted_bytes'] == row['committed_bytes'] == row['total_verified_bytes'], context + ': session outcome/bytes')
        bytes_verified += row['total_verified_bytes']
        if name == 'on':
            require(row['checkpoint_event_schema'] == 2, context + ': event schema')
            require(row['checkpoint_lock_scope'] == ('global' if row['variant'] == 'before' else 'resource'), context + ': lock scope')
            callers = row['checkpoint_caller_events']; stores = row['checkpoint_storage_events']
            require(callers == row['checkpoint_batch_requests'] == row['checkpoint_storage_requests'], context + ': caller/request conservation')
            require(stores == row['checkpoint_batch_groups'], context + ': storage/group conservation')
            require(row['checkpoint_storage_state_write_attempts'] == row['checkpoint_storage_state_writes'] == stores * 2, context + ': manifest/sidecar write conservation')
            require(callers >= row['mib_per_task'] * row['tasks'] * 1024 // row['piece_kib'], context + ': missing completed calls')
            event_counts.append({'artifact_directory': row['artifact_directory'], 'callers': callers, 'storage_groups': stores, 'state_writes': stores * 2})
        else:
            require('rbittorrent::checkpoint_timing:' not in log, context + ': unexpected detail events')
            require(all(row[key] is None for key in (*validator.CHECKPOINT_METRICS, 'checkpoint_event_schema', 'checkpoint_lock_scope')), context + ': off must preserve null details')
        command = read_json(directory / 'command.json')
        expected_command = [frozen['provenance'][row['variant']]['binary'], '--kind', row['kind'], '--tasks', str(row['tasks']), '--mib', str(row['mib_per_task']), '--piece-kib', str(row['piece_kib']), '--storage-layout', row['storage_layout'], '--checkpoint-timing', row['checkpoint_timing']]
        require(command == expected_command, context + ': command binding')
        for field in ('process_seconds', 'cpu_user_seconds', 'cpu_system_seconds', 'cpu_average_cores', 'peak_rss_bytes'):
            require(isinstance(row[field], (int, float)) and not isinstance(row[field], bool) and math.isfinite(row[field]) and row[field] >= 0, context + ': invalid resource measurement')
        require(close(row['cpu_average_cores'], (row['cpu_user_seconds']+row['cpu_system_seconds'])/row['process_seconds']), context + ': CPU ratio')
    require(bytes_verified / 1024**3 == group['expected_verified_gib'], name + ': total verified GiB')
    base_cases = [dict(zip(CASE_FIELDS, (kind, layout, tasks, group['piece_kib'], group['mib_per_task'], group['checkpoint_timing']))) for kind, layout, tasks in itertools.product(group['kinds'], group['storage_layouts'], group['tasks'])]
    scheduled = []
    for iteration in range(-group['warmups_per_case_per_variant'], group['formal_pairs_per_case']):
        offset = max(iteration, 0) % len(base_cases)
        order = ['before', 'after'] if iteration % 2 == 0 else ['after', 'before']
        for item in base_cases[offset:] + base_cases[:offset]:
            scheduled.append({'pair_index':len(scheduled), 'iteration':iteration, 'warmup':iteration < 0, 'case':item, 'order':order})
    require(metadata['schedule'] == scheduled and len(pairs) == len(scheduled) and len(rows) == 2*len(scheduled), name + ': frozen schedule')
    formal = {}
    for plan, pair in zip(scheduled, pairs):
        index = plan['pair_index']; samples = rows[index*2:index*2+2]
        require([row['variant'] for row in samples] == plan['order'], name + ': actual pair order')
        require(all(row['pair_index'] == index and row['iteration'] == plan['iteration'] and row['warmup'] == plan['warmup'] and row['order'] == plan['order'] and case(row) == case(plan['case']) for row in samples), name + ': pair membership')
        by = {row['variant']:row for row in samples}; before=by['before']; after=by['after']
        ratio = after['verified_mib_per_second']/before['verified_mib_per_second']
        expected_pair = {**plan, 'before_artifact':before['artifact_directory'], 'after_artifact':after['artifact_directory'], 'before_mib_per_second':before['verified_mib_per_second'], 'after_mib_per_second':after['verified_mib_per_second'], 'throughput_after_over_before':ratio, 'throughput_change_percent':(ratio-1)*100, 'download_seconds_after_over_before':after['download_seconds']/before['download_seconds']}
        require(pair == expected_pair, name + ': independently recomputed pair differs')
        if not plan['warmup']:
            formal.setdefault(case(plan['case']), []).append(expected_pair)
    require(summary['samples'] == len(rows) and summary['warmup_samples'] == sum(row['warmup'] for row in rows), name + ': summary totals')
    require(len(summary['paired_cases']) == len(formal), name + ': case count')
    report = []; seen = set()
    for saved in summary['paired_cases']:
        key = case(saved['case']); require(key in formal and key not in seen, name + ': summary case identity'); seen.add(key)
        values = formal[key]; ratios = [pair['throughput_after_over_before'] for pair in values]
        b = statistics.median(pair['before_mib_per_second'] for pair in values); a = statistics.median(pair['after_mib_per_second'] for pair in values)
        expected = {'case':saved['case'], 'pairs':len(values), 'orders':[pair['order'] for pair in values],
                    'before_first_pairs':sum(pair['order'][0] == 'before' for pair in values), 'after_first_pairs':sum(pair['order'][0] == 'after' for pair in values),
                    'improved_pairs':sum(value > 1 for value in ratios), 'regressed_pairs':sum(value < 1 for value in ratios),
                    'before_throughput_median':b, 'after_throughput_median':a, 'ratio_of_throughput_medians':a/b,
                    'paired_ratio_median':statistics.median(ratios), 'paired_ratio_min':min(ratios), 'paired_ratio_max':max(ratios)}
        require(saved == expected, name + ': independently recomputed pair summary differs')
        require(expected['before_first_pairs'] == expected['after_first_pairs'] == group['formal_pairs_per_case']//2, name + ': order balance')
        report.append({**expected, 'all_pairs':values, 'slow_pairs_at_least_5_percent':[pair for pair in values if pair['throughput_after_over_before'] <= .95],
                       'regressions_at_least_10_percent':sum(value <= .9 for value in ratios),
                       'by_first_variant':{v:{'pair_changes_percent':[pair['throughput_change_percent'] for pair in values if pair['order'][0] == v],
                                             'paired_ratio_median':statistics.median(pair['throughput_after_over_before'] for pair in values if pair['order'][0] == v)} for v in ('before','after')}})
    for variant in ('before','after'):
        verify_variant_summary(summary['variants'][variant], [row for row in rows if row['variant'] == variant], (*BASE_METRICS, *validator.METRICS, *validator.CHECKPOINT_METRICS))
    return {'name':name, 'validated_samples':len(rows), 'warmup_samples':sum(row['warmup'] for row in rows),
            'formal_samples':sum(not row['warmup'] for row in rows), 'verified_gib':bytes_verified/1024**3,
            'cases':report, 'checkpoint_event_counts':event_counts, 'provenance':metadata['provenance'],
            'environment':{key:metadata[key] for key in ('platform','machine','logical_cpus','python','rustc','checkpoint_timing','rust_log','no_color','tokio_worker_threads_override','scratch_tmpdir','working_directory','timeout_per_sample_seconds')}}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--completed', action='store_true', required=True, help='confirm both frozen measurement groups have completed')
    parser.parse_args()
    require(sha(PLAN_PATH) == FROZEN_PLAN_SHA, 'frozen plan changed since audit preparation')
    frozen=read_json(PLAN_PATH)
    for name, expected in frozen['tools'].items():
        require(sha(REPO/'tools/download-baseline'/name) == expected, 'executed tool changed: '+name)
    spec=importlib.util.spec_from_file_location('baseline_validator',REPO/'tools/download-baseline/run.py')
    validator=importlib.util.module_from_spec(spec); spec.loader.exec_module(validator)
    reports=[audit_group(group,frozen,validator) for group in frozen['groups']]
    require(sum(x['validated_samples'] for x in reports)==56 and sum(x['warmup_samples'] for x in reports)==8 and sum(x['formal_samples'] for x in reports)==48 and sum(x['verified_gib'] for x in reports)==3.5, 'frozen experiment totals')
    envkeys=('platform','machine','logical_cpus','python','rustc','no_color','tokio_worker_threads_override','scratch_tmpdir','working_directory','timeout_per_sample_seconds')
    require(all(reports[0]['environment'][key] == reports[1]['environment'][key] for key in envkeys), 'off/on declared environment differs')
    sha(Path(__file__))
    print(json.dumps({'audit_status':'passed','plan':str(PLAN_PATH),'groups':reports,'input_sha256':INPUTS,
                      'limits':['Raw fixture, session and checkpoint parsers are reused as validators; schedule, all pair arithmetic and every summary metric are recomputed independently without calling run.aggregate or compare.pair_summary.',
                                'os.wait4 CPU/RSS measurements cannot be independently replayed after process exit; their finite values, ratio arithmetic and summary aggregation are checked.',
                                'Source roots are caller-declared build provenance, checked against frozen hashes and current files; hashes alone do not prove compilation from arbitrary sources.',
                                'off/on are separately collected groups, not a logging-overhead experiment; on stages cannot diagnose specific off samples. Negative pairs are retained; thresholds are descriptive.']},indent=2))


if __name__=='__main__':
    main()
