#!/usr/bin/env python3
"""Read-only post-run audit. Run only after all three frozen experiment groups finish."""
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
EXPERIMENT = {
    'main': {'kinds': ['v1', 'hybrid'], 'storage_layouts': ['isolated', 'shared'], 'tasks': [1, 4],
             'mib_per_task': 64, 'piece_kib': 256, 'checkpoint_timing': 'off',
             'warmups_per_case_per_variant': 1, 'formal_pairs_per_case': 4,
             'expected_runs': 80, 'expected_verified_gib': 12.5},
    'long': {'kinds': ['v1', 'hybrid'], 'storage_layouts': ['shared'], 'tasks': [1],
             'mib_per_task': 256, 'piece_kib': 256, 'checkpoint_timing': 'off',
             'warmups_per_case_per_variant': 1, 'formal_pairs_per_case': 4,
             'expected_runs': 20, 'expected_verified_gib': 5},
    'diagnostic': {'kinds': ['v1', 'hybrid'], 'storage_layouts': ['shared'], 'tasks': [1],
             'mib_per_task': 64, 'piece_kib': 256, 'checkpoint_timing': 'on',
             'warmups_per_case_per_variant': 1, 'formal_pairs_per_case': 4,
             'expected_runs': 20, 'expected_verified_gib': 1.25},
}
BEFORE_SHA = 'af5a401b2bd5d8359a31be88c18de61d289b48cec39e568e9eeddcea715dd5e7'
CASE_FIELDS = ('kind', 'storage_layout', 'tasks', 'piece_kib', 'mib_per_task', 'checkpoint_timing')


def read_json(path):
    return json.loads(path.read_text())


def read_lines(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def sha(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def check(condition, context):
    if not condition:
        raise AssertionError(context)


def close(a, b):
    return math.isclose(a, b, rel_tol=1e-12, abs_tol=1e-12)


def case_key(row):
    return tuple(row[field] for field in CASE_FIELDS)


def fingerprint(fp, runner):
    root = Path(fp['source_root'])
    check(subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip() == fp['git_head'], 'live source HEAD differs')
    diff = runner.production_source_diff(root)
    check(hashlib.sha256(diff).hexdigest() == fp['production_diff_sha256'], 'live production diff hash differs')
    check(bool(diff) == fp['production_dirty'], 'production dirty flag differs')
    check(sha(Path(fp['binary'])) == fp['binary_sha256'], 'retained binary hash differs')
    harness = hashlib.sha256()
    for source in sorted([root / 'examples/download_baseline.rs', *(root / 'examples/download_baseline').glob('*.rs')]):
        harness.update(str(source.relative_to(root)).encode() + b'\0' + source.read_bytes())
    check(harness.hexdigest() == fp['harness_sha256'], 'harness source hash differs')
    check(sha(root / 'tools/download-baseline/run.py') == fp['source_runner_sha256'], 'source runner hash differs')
    return diff


def audit_group(name, plan, runner, folder, frozen, binding):
    folder = folder.resolve(strict=True)
    check(not (folder / 'failure.json').exists(), name + ': failed group')
    metadata = read_json(folder / 'metadata.json')
    summary = read_json(folder / 'summary.json')
    records = read_lines(folder / 'results.jsonl')
    pairs = read_lines(folder / 'pairs.jsonl')
    check(summary['status'] == 'success', name + ': incomplete summary')
    check(len(records) == plan['expected_runs'], name + ': sample count')
    check(metadata['warmups_per_case_per_variant'] == plan['warmups_per_case_per_variant'], name + ': warmup plan')
    check(metadata['formal_pairs_per_case'] == plan['formal_pairs_per_case'], name + ': repetitions plan')
    check(metadata['checkpoint_timing'] == plan['checkpoint_timing'], name + ': timing plan')
    check(metadata['rust_log'] == (runner.TIMING_FILTER if plan['checkpoint_timing'] == 'on' else 'info'), name + ': log filter')
    check(metadata['no_color'] == '1', name + ': ANSI contract')
    check(metadata['provenance'] == binding['provenance'], name + ': pre-run binding differs')
    check(metadata['executed_runner_sha256'] == binding['executed_runner_sha256'] and metadata['compare_sha256'] == binding['compare_sha256'], name + ': pre-run tool binding differs')
    check(sha(REPO / 'tools/download-baseline/run.py') == metadata['executed_runner_sha256'], name + ': executed runner hash')
    check(sha(REPO / 'tools/download-baseline/compare.py') == metadata['compare_sha256'], name + ': compare hash')
    for variant, expected in binding['provenance'].items():
        expected_sha = expected['binary_sha256']
        fp = metadata['provenance'][variant]
        check(fp['binary_sha256'] == expected_sha, name + ': planned binary ' + variant)
        diff = fingerprint(fp, runner)
        check(diff == (folder / (variant + '.production.diff')).read_bytes(), name + ': archived source diff ' + variant)
    for variant in ('before', 'after'):
        fp = metadata['provenance'][variant]
        check(fp['git_head'] == frozen['baseline_head'], name + ': planned HEAD ' + variant)
        check(Path(fp['binary']).resolve() == Path(frozen[variant + '_binary']).resolve(), name + ': planned binary path ' + variant)
        check(Path(fp['source_root']).resolve() == Path(frozen[variant + '_source_root']).resolve(), name + ': planned source root ' + variant)
    check(not metadata['provenance']['before']['production_dirty'], name + ': baseline must be clean')
    check(metadata['provenance']['before']['harness_sha256'] == metadata['provenance']['after']['harness_sha256'], name + ': fixture mismatch')
    check(summary['samples'] == len(records), name + ': summary sample count')
    check(summary['warmup_samples'] == sum(record['warmup'] for record in records), name + ': summary warmups')
    artifact_names = [record['artifact_directory'] for record in records]
    check(len(set(artifact_names)) == len(artifact_names), name + ': duplicate artifact directory')
    actual_directories = {child.name for child in folder.iterdir() if child.is_dir()
                          and any((child / file).exists() for file in ('command.json', 'stdout.jsonl', 'stderr.log'))}
    check(actual_directories == set(artifact_names), name + ': orphaned or missing sample artifacts')
    input_hashes = {file: sha(folder / file) for file in ('metadata.json', 'results.jsonl', 'pairs.jsonl', 'summary.json', 'before.production.diff', 'after.production.diff')}
    sample_hashes = []
    total_bytes = 0
    for record in records:
        context = name + '/' + record['artifact_directory']
        check(record['status'] == 'success', context + ': failed sample')
        sample = (folder / record['artifact_directory']).resolve(strict=True)
        sample.relative_to(folder)
        sample_hashes.append({'artifact_directory': record['artifact_directory'], **{file: sha(sample / file) for file in ('command.json', 'stdout.jsonl', 'stderr.log')}})
        raw = runner.load_fixture(sample / 'stdout.jsonl', record['kind'], record['tasks'], record['mib_per_task'], record['piece_kib'], record['storage_layout'], record['checkpoint_timing'])
        log = (sample / 'stderr.log').read_text()
        measured = runner.session_metrics(log)
        measured.update(runner.checkpoint_metrics(log, record['kind'], {t['task_id'] for t in raw['task_results']}, plan['checkpoint_timing'] == 'on'))
        measured.update(raw)
        for key, value in measured.items():
            check(record[key] == value, context + ': raw parser mismatch ' + key)
        check(record['failed_sessions'] == 0, context + ': failed peer session')
        check(record['committed_bytes'] == record['total_verified_bytes'], context + ': committed byte mismatch')
        total_bytes += record['total_verified_bytes']
        if plan['checkpoint_timing'] == 'off':
            check('rbittorrent::checkpoint_timing:' not in log, context + ': unexpected detailed logs')
        else:
            check(record['checkpoint_lock_scope'] == 'resource', context + ': both versions must use resource locks')
            check(record['checkpoint_event_schema'] == 2, context + ': expected schema2')
        command = read_json(sample / 'command.json')
        expected = [metadata['provenance'][record['variant']]['binary'], '--kind', record['kind'], '--tasks', str(record['tasks']), '--mib', str(record['mib_per_task']), '--piece-kib', str(record['piece_kib']), '--storage-layout', record['storage_layout'], '--checkpoint-timing', record['checkpoint_timing']]
        check(command == expected, context + ': command mismatch')
    check(total_bytes / 1024**3 == plan['expected_verified_gib'], name + ': total bytes plan')
    expected_cases = [(kind, layout, tasks, plan['piece_kib'], plan['mib_per_task'], plan['checkpoint_timing']) for kind, layout, tasks in itertools.product(plan['kinds'], plan['storage_layouts'], plan['tasks'])]
    expected_schedule = []
    for iteration in range(-plan['warmups_per_case_per_variant'], plan['formal_pairs_per_case']):
        offset = max(iteration, 0) % len(expected_cases)
        order = ['before', 'after'] if iteration % 2 == 0 else ['after', 'before']
        for case in expected_cases[offset:] + expected_cases[:offset]:
            expected_schedule.append((iteration, case, order))
    check(len(metadata['schedule']) == len(expected_schedule) == len(pairs), name + ': pair count')
    grouped = {}
    for index, (iteration, case, order) in enumerate(expected_schedule):
        scheduled = metadata['schedule'][index]
        check((scheduled['iteration'], case_key(scheduled['case']), scheduled['order']) == (iteration, case, order), name + ': plan order ' + str(index))
        samples = records[2*index:2*index+2]
        check([sample['variant'] for sample in samples] == order, name + ': actual order ' + str(index))
        check(all(sample['pair_index'] == index and sample['iteration'] == iteration and sample['warmup'] == (iteration < 0) and case_key(sample) == case for sample in samples), name + ': pair identity')
        by = {sample['variant']: sample for sample in samples}
        ratio = by['after']['verified_mib_per_second'] / by['before']['verified_mib_per_second']
        duration = by['after']['download_seconds'] / by['before']['download_seconds']
        pair = pairs[index]
        check(pair['pair_index'] == index and pair['iteration'] == iteration and pair['order'] == order and pair['warmup'] == (iteration < 0) and case_key(pair['case']) == case, name + ': saved pair identity')
        check(close(pair['throughput_after_over_before'], ratio) and close(pair['throughput_change_percent'], (ratio-1)*100) and close(pair['download_seconds_after_over_before'], duration), name + ': saved ratio')
        check(pair['before_artifact'] == by['before']['artifact_directory'] and pair['after_artifact'] == by['after']['artifact_directory'], name + ': pair artifacts')
        if iteration >= 0:
            grouped.setdefault(case, []).append((by, ratio, order))
    check(len(summary['paired_cases']) == len(grouped), name + ': summary case count')
    output = []
    for case, values in grouped.items():
        before = statistics.median(by['before']['verified_mib_per_second'] for by, _, _ in values)
        after = statistics.median(by['after']['verified_mib_per_second'] for by, _, _ in values)
        ratios = [ratio for _, ratio, _ in values]
        saved = next(row for row in summary['paired_cases'] if case_key(row['case']) == case)
        check(close(saved['before_throughput_median'], before) and close(saved['after_throughput_median'], after), name + ': summary medians')
        check(close(saved['ratio_of_throughput_medians'], after/before) and close(saved['paired_ratio_median'], statistics.median(ratios)), name + ': summary ratios')
        check(close(saved['paired_ratio_min'], min(ratios)) and close(saved['paired_ratio_max'], max(ratios)), name + ': summary extrema')
        check(saved['pairs'] == len(values) and saved['orders'] == [order for _, _, order in values], name + ': summary samples/order')
        check(saved['before_first_pairs'] == saved['after_first_pairs'] == len(values)//2, name + ': balanced counts')
        check(saved['improved_pairs'] == sum(ratio > 1 for ratio in ratios) and saved['regressed_pairs'] == sum(ratio < 1 for ratio in ratios), name + ': summary sign counts')
        worst = min(values, key=lambda value: value[1])
        output.append({'case': dict(zip(CASE_FIELDS, case)), 'before_median_mib_s': before, 'after_median_mib_s': after,
                       'median_ratio_change_percent': (after/before-1)*100,
                       'paired_ratio_median_change_percent': (statistics.median(ratios)-1)*100,
                       'paired_changes_percent': [(ratio-1)*100 for ratio in ratios],
                       'worst_pair': {variant: worst[0][variant]['artifact_directory'] for variant in ('before', 'after')},
                       'improved_pairs': sum(ratio > 1 for ratio in ratios),
                       'regressed_pairs': sum(ratio < 1 for ratio in ratios),
                       'regressions_at_least_5_percent': sum(ratio <= 0.95 for ratio in ratios),
                       'regressions_at_least_10_percent': sum(ratio <= 0.90 for ratio in ratios),
                       'total_pairs': len(ratios),
                       'by_execution_order': {first: {
                           'pairs': sum(order[0] == first for _, _, order in values),
                           'paired_changes_percent': [(ratio-1)*100 for _, ratio, order in values if order[0] == first],
                           'paired_change_median_percent': (statistics.median(ratio for _, ratio, order in values if order[0] == first)-1)*100}
                           for first in ('before', 'after')}})
    for variant in ('before', 'after'):
        check(summary['variants'][variant] == runner.aggregate([row for row in records if row['variant'] == variant]), name + ': all single-variant summary fields')
    check(all(sha(folder / file) == value for file, value in input_hashes.items()), name + ': input changed during audit')
    return {'name': name, 'input_sha256': input_hashes, 'sample_sha256': sample_hashes, 'validated_samples': len(records), 'warmup_samples': sum(row['warmup'] for row in records),
            'verified_gib': total_bytes/1024**3, 'provenance': metadata['provenance'], 'cases': output}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--completed', action='store_true', required=True,
                        help='explicit acknowledgement that all three groups finished')
    parser.add_argument('--plan', type=Path, required=True)
    parser.add_argument('--binding', type=Path, required=True)
    for name in EXPERIMENT:
        parser.add_argument('--' + name, type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    frozen = read_json(args.plan)
    binding = read_json(args.binding)
    plan_hash = sha(args.plan)
    binding_hash = sha(args.binding)
    check(binding['plan_sha256'] == plan_hash, 'binding refers to another plan')
    check(frozen['design_frozen_before_results'] is True, 'plan must be frozen before any results')
    for name, expected in EXPERIMENT.items():
        effective = frozen['groups'][name]
        check(all(effective[key] == value for key, value in expected.items()), 'root plan differs from embedded design: ' + name)
    check(set(binding['provenance']) == {'before', 'after'}, 'both bound variants required')
    check(frozen['before_binary_sha256'] == binding['provenance']['before']['binary_sha256'] == BEFORE_SHA,
          'baseline must be old resource-lock binary, not historical global-lock binary')
    check(binding['provenance']['after']['binary_sha256'] != BEFORE_SHA, 'after binary must differ from retained baseline')
    check(frozen['expected_total_runs'] == 120 and frozen['expected_verified_gib'] == 18.75, 'frozen totals differ')
    check(frozen['expected_warmup_runs'] == 24 and frozen['expected_formal_runs'] == 96, 'frozen warmup/formal counts differ')
    check(len(frozen['baseline_head']) == 40, 'full planned source HEAD required')
    for variant in ('before', 'after'):
        for field in ('binary_sha256', 'production_diff_sha256'):
            value = binding['provenance'][variant][field]
            check(len(value) == 64 and all(char in '0123456789abcdef' for char in value), 'invalid bound hash ' + field)
    spec = importlib.util.spec_from_file_location('baseline_runner', REPO / 'tools/download-baseline/run.py')
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    groups = [audit_group(name, EXPERIMENT[name], runner, getattr(args, name), frozen, binding) for name in EXPERIMENT]
    check(sum(group['validated_samples'] for group in groups) == 120, 'total samples')
    check(sum(group['warmup_samples'] for group in groups) == 24, 'total warmup samples')
    check(sum(group['verified_gib'] for group in groups) == 18.75, 'total bytes')
    check(sha(args.plan) == plan_hash and sha(args.binding) == binding_hash, 'plan or binding changed during audit')
    result = {'status': 'passed', 'audit_sha256': sha(Path(__file__)), 'plan_sha256': plan_hash, 'binding_sha256': binding_hash,
              'comparison': 'old directory resource lock versus batched blocking directory resolution; no direct global-lock control',
              'scope': 'raw output/log validation, retained source/binary/tools fingerprints, frozen schedule, independent pair statistics, full single-variant aggregation; CPU/RSS cannot be independently remeasured from completed process logs',
              'design': EXPERIMENT, 'groups': groups}
    with args.output.open('x') as stream:
        json.dump(result, stream, indent=2, allow_nan=False)
        stream.write('\n')
    print(f"audited {sum(group['validated_samples'] for group in groups)} samples into {args.output}")


if __name__ == '__main__':
    main()
