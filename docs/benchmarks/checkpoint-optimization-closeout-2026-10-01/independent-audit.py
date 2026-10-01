#!/usr/bin/env python3
"""Read-only independent audit of one or more balanced compare.py matrices."""
import argparse
from collections import defaultdict
import hashlib
import importlib.util
import itertools
import json
import math
import os
from pathlib import Path
import re
import statistics
import subprocess
import sys
import unittest
from unittest.mock import patch

REPO = Path('/home/user/rbittorrent')
CASE = ('kind', 'storage_layout', 'tasks', 'piece_kib', 'mib_per_task', 'checkpoint_timing')
SESSION = ('accepted_bytes', 'committed_bytes', 'payload_wait_us', 'payload_io_us', 'checkpoint_wait_us')
BASE_METRICS = ('verified_mib_per_second', 'download_seconds', 'shutdown_ms', 'process_seconds',
                'cpu_user_seconds', 'cpu_system_seconds', 'cpu_average_cores', 'peak_rss_bytes', *SESSION)
GROUP = ('kind', 'storage_layout', 'checkpoint_timing', 'checkpoint_event_schema', 'checkpoint_lock_scope', 'tasks', 'piece_kib')
ANSI = re.compile(r'\x1b\[[0-9;]*m')


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique(items):
    value = {}
    for key, item in items:
        require(key not in value, f'duplicate JSON key: {key}')
        value[key] = item
    return value


def loads(raw):
    def reject(value):
        raise ValueError(f'nonfinite JSON: {value}')
    return json.loads(raw, object_pairs_hook=unique, parse_constant=reject)


def finite(value, context, positive=False, integer=False):
    require(type(value) in ((int,) if integer else (int, float)), f'{context}: invalid numeric type')
    require(math.isfinite(value) and (value > 0 if positive else value >= 0), f'{context}: invalid numeric value')
    return value


def same(actual, expected, context):
    if isinstance(expected, dict):
        require(isinstance(actual, dict) and actual.keys() == expected.keys(), f'{context}: object keys differ')
        for key in expected:
            same(actual[key], expected[key], f'{context}.{key}')
    elif isinstance(expected, list):
        require(isinstance(actual, list) and len(actual) == len(expected), f'{context}: array differs')
        for i, (a, b) in enumerate(zip(actual, expected)):
            same(a, b, f'{context}[{i}]')
    elif type(expected) in (float, int):
        require(type(actual) in (float, int) and math.isfinite(actual), f'{context}: invalid number')
        if type(expected) is int:
            require(type(actual) is int and actual == expected, f'{context}: integer mismatch')
        else:
            require(math.isclose(actual, expected, rel_tol=1e-12, abs_tol=1e-12), f'{context}: {actual} != {expected}')
    else:
        require(type(actual) is type(expected) and actual == expected, f'{context}: {actual!r} != {expected!r}')


def statistics3(values):
    require(bool(values), 'empty statistical population')
    return {'median': statistics.median(values), 'min': min(values), 'max': max(values)}


def check_case(case):
    require(set(case) == set(CASE), 'unexpected case fields')
    require(case['kind'] in ('v1', 'hybrid', 'v2'), 'invalid kind')
    require(case['storage_layout'] in ('isolated', 'shared'), 'invalid storage layout')
    require(case['checkpoint_timing'] in ('on', 'off'), 'invalid checkpoint mode')
    for field in ('tasks', 'piece_kib', 'mib_per_task'):
        finite(case[field], field, positive=True, integer=True)
    require(case['tasks'] in (1, 4) and case['mib_per_task'] <= 4096, 'unsupported fixture dimensions')
    piece = case['piece_kib']
    require(16 <= piece <= 16384 and piece & (piece - 1) == 0, 'invalid piece size')


def declared_cases(command):
    require(isinstance(command, list) and command and all(isinstance(v, str) for v in command), 'invalid invocation command')
    options = {}
    index = 1
    while index < len(command):
        flag = command[index]
        require(flag.startswith('--') and index + 1 < len(command) and flag not in options,
                'malformed/duplicate invocation option')
        options[flag] = command[index + 1]
        index += 2
    values = [options.get('--kinds', 'v2').split(','), options.get('--storage-layouts', 'isolated,shared').split(','),
              [int(v) for v in options.get('--tasks', '1').split(',')],
              [int(v) for v in options.get('--piece-kib', '256').split(',')]]
    require(all(v and len(set(v)) == len(v) for v in values), 'duplicate invocation case dimension')
    cases = [dict(kind=k, storage_layout=l, tasks=t, piece_kib=p,
                  mib_per_task=int(options.get('--mib', '256')),
                  checkpoint_timing=options.get('--checkpoint-timing', 'off'))
             for k, l, t, p in itertools.product(*values)]
    return cases, int(options.get('--warmups', '1')), int(options.get('--repetitions', '4'))


def checked_schedule(metadata, warmups=1, formal=4):
    same(metadata['warmups_per_case_per_variant'], warmups, 'warmup count')
    same(metadata['formal_pairs_per_case'], formal, 'formal count')
    require(formal > 0 and formal % 2 == 0 and warmups >= 0, 'invalid balanced design')
    plans = metadata['schedule']
    require(isinstance(plans, list) and plans, 'missing schedule')
    cases = [p['case'] for p in plans if p['iteration'] == -warmups]
    require(cases and len({tuple(sorted(c.items())) for c in cases}) == len(cases), 'duplicate/empty cases')
    command_cases, command_warmups, command_formal = declared_cases(metadata['command'])
    same(cases, command_cases, 'schedule cases vs invocation Cartesian product')
    same(command_warmups, warmups, 'invocation warmups')
    same(command_formal, formal, 'invocation formal count')
    for case in cases:
        check_case(case)
        same(case['checkpoint_timing'], metadata['checkpoint_timing'], 'case timing mode')
    expected = []
    for iteration in range(-warmups, formal):
        offset = max(0, iteration) % len(cases)
        for case in cases[offset:] + cases[:offset]:
            expected.append({'pair_index': len(expected), 'iteration': iteration,
                             'warmup': iteration < 0, 'case': case,
                             'order': ['before', 'after'] if iteration % 2 == 0 else ['after', 'before']})
    same(plans, expected, 'complete schedule')
    return expected


def fixture_result(raw, case):
    lines = raw.splitlines()
    require(len(lines) == 1, 'fixture must emit exactly one JSON line')
    result = loads(lines[0])
    for key, value in {'schema_version': 2, **case, 'total_verified_bytes': case['tasks'] * case['mib_per_task'] * 1048576}.items():
        same(result.get(key), value, f'fixture {key}')
    finite(result['download_seconds'], 'download_seconds', positive=True)
    finite(result['shutdown_ms'], 'shutdown_ms')
    rows = result.get('task_results')
    require(isinstance(rows, list) and len(rows) == case['tasks'], 'missing task validation')
    seen_indices, seen_ids = set(), set()
    for task in rows:
        index = finite(task.get('task'), 'task index', integer=True)
        require(index not in seen_indices and index < case['tasks'], 'duplicate/out of range task')
        seen_indices.add(index)
        identity = task.get('task_id')
        require(isinstance(identity, str) and identity and identity not in seen_ids, 'invalid/duplicate task ID')
        seen_ids.add(identity)
        require(task.get('verified') is True and task.get('checkpoint_complete') is True, 'payload/checkpoint validation failed')
        same(task.get('verified_bytes'), case['mib_per_task'] * 1048576, 'per-task verified bytes')
    result['verified_mib_per_second'] = result['total_verified_bytes'] / 1048576 / result['download_seconds']
    return result


def session_result(raw):
    output = dict.fromkeys(SESSION, 0)
    output.update(sessions=0, failed_sessions=0)
    for raw_line in raw.splitlines():
        line = ANSI.sub('', raw_line)
        if 'peer session summary' not in line:
            continue
        output['sessions'] += 1
        outcomes = re.findall(r'\bfailed=([^\s]+)', line)
        same(outcomes, ['false'], 'session must succeed')
        for name in SESSION:
            fields = re.findall(r'\b' + name + r'=([^\s]+)', line)
            require(len(fields) == 1 and re.fullmatch(r'[0-9]+', fields[0]), f'invalid session metric {name}')
            output[name] += int(fields[0])
    require(output['sessions'] > 0, 'missing session summaries')
    return output


def pair_result(plan, samples):
    a, b = samples['before'], samples['after']
    ratio = b['verified_mib_per_second'] / a['verified_mib_per_second']
    return {**plan, 'before_artifact': a['artifact_directory'], 'after_artifact': b['artifact_directory'],
            'before_mib_per_second': a['verified_mib_per_second'], 'after_mib_per_second': b['verified_mib_per_second'],
            'throughput_after_over_before': ratio, 'throughput_change_percent': (ratio - 1) * 100,
            'download_seconds_after_over_before': b['download_seconds'] / a['download_seconds']}


def paired_summary(pairs):
    groups = defaultdict(list)
    for pair in pairs:
        if not pair['warmup']:
            groups[tuple(sorted(pair['case'].items()))].append(pair)
    output = []
    for case, rows in sorted(groups.items()):
        a = statistics.median(r['before_mib_per_second'] for r in rows)
        b = statistics.median(r['after_mib_per_second'] for r in rows)
        ratios = [r['throughput_after_over_before'] for r in rows]
        output.append({'case': dict(case), 'pairs': len(rows), 'orders': [r['order'] for r in rows],
                       'before_first_pairs': sum(r['order'][0] == 'before' for r in rows),
                       'after_first_pairs': sum(r['order'][0] == 'after' for r in rows),
                       'improved_pairs': sum(r > 1 for r in ratios), 'regressed_pairs': sum(r < 1 for r in ratios),
                       'before_throughput_median': a, 'after_throughput_median': b,
                       'ratio_of_throughput_medians': b / a, 'paired_ratio_median': statistics.median(ratios),
                       'paired_ratio_min': min(ratios), 'paired_ratio_max': max(ratios)})
    return output


def numeric_summary(records, fields):
    groups = defaultdict(list)
    for row in records:
        if not row['warmup']:
            groups[tuple(row[field] for field in GROUP)].append(row)
    output = []
    for key, rows in sorted(groups.items()):
        result = {**dict(zip(GROUP, key)), 'samples': len(rows)}
        for field in fields:
            values = [r[field] for r in rows]
            if all(v is None for v in values):
                result[field] = None
            else:
                require(all(v is not None for v in values), f'partially missing metric {field}')
                result[field] = statistics3(values)
        output.append(result)
    return output


class Audit:
    def __init__(self, runner, manifests, warmups=1, formal=4):
        self.runner = runner
        self.inputs = {}
        self.warmups = warmups
        self.formal = formal
        self.builds = []
        for path in manifests:
            record = self.json(path)
            for label, build in record['builds'].items():
                require(isinstance(build.get('fingerprint'), dict), 'build lacks fingerprint')
                self.builds.append((str(path), label, build))

    def bytes(self, path):
        path = Path(path).resolve(strict=True)
        raw = path.read_bytes()
        sha = hashlib.sha256(raw).hexdigest()
        previous = self.inputs.setdefault(str(path), {'sha256': sha, 'bytes': len(raw)})
        same(previous, {'sha256': sha, 'bytes': len(raw)}, 'input changed during audit')
        return raw

    def json(self, path):
        return loads(self.bytes(path))

    def jsonl(self, path):
        return [loads(line) for line in self.bytes(path).splitlines()]

    def hash_matches(self, path, expected):
        actual = hashlib.sha256(self.bytes(path)).hexdigest()
        same(actual, expected, f'SHA {path}')
        return actual

    def provenance(self, root, metadata):
        same(metadata['build_profile_required'], 'release', 'required build profile')
        same(metadata['no_color'], '1', 'no-color setting')
        expected_filter = 'info,rbittorrent::checkpoint_timing=debug' if metadata['checkpoint_timing'] == 'on' else 'info'
        same(metadata['rust_log'], expected_filter, 'log filter')
        self.hash_matches(Path(self.runner.__file__), metadata['executed_runner_sha256'])
        self.hash_matches(Path(self.runner.__file__).with_name('compare.py'), metadata['compare_sha256'])
        output = {}
        for variant in ('before', 'after'):
            fp = metadata['provenance'][variant]
            matches = [(p, label, build) for p, label, build in self.builds if build['fingerprint'] == fp]
            require(matches, f'{variant}: no exact fingerprint binding in supplied build records')
            record_path, label, build = matches[0]
            same(build['profile'], 'release', f'{variant} profile')
            same(build['features'], [], f'{variant} default features')
            command = build['command']
            require('--release' in command and '--features' not in command and '--all-features' not in command,
                    f'{variant}: build command conflicts with default release settings')
            require(build['rustflags'] in (None, ''), f'{variant}: unexpected RUSTFLAGS')
            self.hash_matches(build['build_log_path'], build['build_log_sha256'])
            self.hash_matches(fp['binary'], fp['binary_sha256'])
            self.hash_matches(root / f'{variant}.production.diff', fp['production_diff_sha256'])
            same(bool((root / f'{variant}.production.diff').stat().st_size), fp['production_dirty'], 'dirty source flag')
            source = Path(fp['source_root'])
            self.hash_matches(source / 'tools/download-baseline/run.py', fp['source_runner_sha256'])
            harness = hashlib.sha256()
            for path in sorted([source / 'examples/download_baseline.rs', *(source / 'examples/download_baseline').glob('*.rs')]):
                harness.update(str(path.relative_to(source)).encode() + b'\0' + self.bytes(path))
            same(harness.hexdigest(), fp['harness_sha256'], f'{variant} harness')
            tree = subprocess.check_output(['git', 'rev-parse', fp['git_head'] + '^{tree}'], cwd=source, text=True).strip()
            current_head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=source, text=True).strip()
            same(current_head, fp['git_head'], f'{variant}: frozen source HEAD changed; restore snapshot before auditing')
            current_diff = frozen_production_diff(source)
            same(hashlib.sha256(current_diff).hexdigest(), fp['production_diff_sha256'],
                 f'{variant}: frozen production source changed; restore snapshot before auditing')
            for path in [source / 'Cargo.toml', source / 'Cargo.lock', *sorted((source / 'src').rglob('*.rs'))]:
                self.bytes(path)
            binding = self.json(build['source_binding_path']) if build.get('source_binding_path') else None
            if binding:
                for source_key in ('source_head', 'frozen_source_head'):
                    if source_key in binding:
                        same(binding[source_key], fp['git_head'], 'binding source commit')
                if 'binary_sha256' in binding:
                    same(binding['binary_sha256'], fp['binary_sha256'], 'binding binary')
                if 'harness_sha256' in binding:
                    same(binding['harness_sha256'], fp['harness_sha256'], 'binding harness')
                for relative, expected in binding.get('transplants', {}).items():
                    self.hash_matches(source / relative, expected)
                if 'reused_build_manifest' in binding:
                    previous_path = REPO / binding['reused_build_manifest']
                    self.hash_matches(previous_path, binding['reused_build_manifest_sha256'])
                    previous = self.json(previous_path)
                    candidates = [b for b in previous['builds'].values()
                                  if b['fingerprint']['binary_sha256'] == fp['binary_sha256']]
                    require(candidates, 'reused binary not present in retained build record')
                    require(any(b['fingerprint']['production_diff_sha256'] == binding['archived_build_patch_sha256']
                                and b['fingerprint']['git_head'] == binding['prior_source_head'] for b in candidates),
                            'reused source patch/commit binding differs from original build')
                    require(binding.get('applied_build_patch_production_tree_matches_69ce79b') is True,
                            'missing reused-tree equivalence record')
            output[variant] = {'build_record': record_path, 'build_label': label, 'fingerprint': fp,
                               'recorded_git_tree': tree, 'live_head_at_audit': current_head,
                               'frozen_source_head_and_production_diff_verified': True,
                               'source_binding': binding,
                               'limit': 'Binary-source association relies on retained build commands, logs and source-binding records; hashes alone do not establish compilation provenance. Frozen live HEAD and reconstructed production patch are required to match the build fingerprint; later edits require restoring that snapshot.'}
        same(metadata['provenance']['before']['harness_sha256'], metadata['provenance']['after']['harness_sha256'], 'identical fixture harness')
        return output

    def directory(self, directory):
        root = Path(directory).resolve(strict=True)
        require(not (root / 'failure.json').exists(), 'matrix has failure.json')
        metadata = self.json(root / 'metadata.json')
        same(metadata['schema_version'], 1, 'compare metadata schema')
        plans = checked_schedule(metadata, self.warmups, self.formal)
        records = self.jsonl(root / 'results.jsonl')
        saved_pairs = self.jsonl(root / 'pairs.jsonl')
        summary = self.json(root / 'summary.json')
        require(len(records) == len(plans) * 2 and len(saved_pairs) == len(plans), 'missing/extra records or pairs')
        provenance = self.provenance(root, metadata)
        samples, pairs, artifacts = [], [], set()
        for plan in plans:
            by_variant = {}
            for variant in plan['order']:
                index = len(samples)
                row = records[index]
                for key, value in {**plan['case'], 'variant': variant, 'iteration': plan['iteration'],
                                   'pair_index': plan['pair_index'], 'order': plan['order'], 'warmup': plan['warmup'], 'status': 'success'}.items():
                    same(row.get(key), value, f'row {index} {key}')
                artifact = (root / row['artifact_directory']).resolve(strict=True)
                require(artifact.is_relative_to(root) and artifact not in artifacts, 'duplicate/escaped artifact directory')
                artifacts.add(artifact)
                command = self.json(artifact / 'command.json')
                expected = [metadata['provenance'][variant]['binary']]
                for flag, key in [('--kind','kind'), ('--tasks','tasks'), ('--mib','mib_per_task'),
                                  ('--piece-kib','piece_kib'), ('--storage-layout','storage_layout'), ('--checkpoint-timing','checkpoint_timing')]:
                    expected.extend((flag, str(plan['case'][key])))
                same(command, expected, f'row {index} command')
                raw = self.bytes(artifact / 'stdout.jsonl').decode()
                fixture = fixture_result(raw, plan['case'])
                for key, value in fixture.items():
                    same(row.get(key), value, f'row {index} fixture {key}')
                case = plan['case']
                cross = self.runner.load_fixture(artifact / 'stdout.jsonl', case['kind'], case['tasks'], case['mib_per_task'], case['piece_kib'], case['storage_layout'], case['checkpoint_timing'])
                same(cross, fixture, 'independent fixture cross-check')
                stderr = self.bytes(artifact / 'stderr.log').decode()
                session = session_result(stderr)
                same(session, self.runner.session_metrics(stderr), 'independent session cross-check')
                same(session['committed_bytes'], fixture['total_verified_bytes'], 'committed/verified bytes')
                for key, value in session.items():
                    same(row.get(key), value, f'row {index} session {key}')
                if case['checkpoint_timing'] == 'off':
                    require('rbittorrent::checkpoint_timing:' not in stderr, 'off result has timing events')
                timing = self.runner.checkpoint_metrics(stderr, case['kind'], {t['task_id'] for t in fixture['task_results']}, case['checkpoint_timing'] == 'on')
                for key, value in timing.items():
                    if key in row:
                        same(row[key], value, f'row {index} timing {key}')
                    else:
                        require(key in self.runner.CHECKPOINT_SCOPE_METRICS, f'row {index}: missing timing field {key}')
                for field in ('process_seconds', 'cpu_user_seconds', 'cpu_system_seconds', 'peak_rss_bytes', 'cpu_average_cores'):
                    finite(row[field], field, positive=field in ('process_seconds','peak_rss_bytes'), integer=field == 'peak_rss_bytes')
                cpu = row['cpu_user_seconds'] + row['cpu_system_seconds']
                same(row['cpu_average_cores'], cpu / row['process_seconds'], 'derived CPU average')
                recalculated = {**row, **fixture, **session, 'cpu_total_seconds': cpu}
                samples.append(recalculated)
                by_variant[variant] = recalculated
            pair = pair_result(plan, by_variant)
            same(saved_pairs[len(pairs)], pair, 'independently recomputed pair')
            pairs.append(pair)
        paired = paired_summary(pairs)
        same(summary['status'], 'success', 'summary status')
        same(summary['samples'], len(samples), 'summary samples')
        same(summary['warmup_samples'], sum(r['warmup'] for r in samples), 'summary warmups')
        same(summary['paired_cases'], paired, 'independent paired summary')
        extra = {}
        for variant in ('before','after'):
            selected = [r for r in samples if r['variant'] == variant]
            checkpoint_fields = sorted(k for k in selected[0] if k.startswith(('checkpoint_caller_','checkpoint_batch_','checkpoint_storage_')))
            same(summary['variants'][variant], numeric_summary(selected, (*BASE_METRICS, *checkpoint_fields)), 'independent numeric summary ' + variant)
            extra[variant] = numeric_summary(selected, (*BASE_METRICS, 'cpu_total_seconds'))
        return {'directory': str(root), 'status': 'passed', 'samples': len(samples),
                'warmup_samples': sum(r['warmup'] for r in samples),
                'total_verified_bytes': sum(r['total_verified_bytes'] for r in samples),
                'provenance': provenance, 'paired_cases': paired, 'resource_summaries': extra,
                'pairs': pairs, 'observed_timing_schemas': sorted({r['checkpoint_event_schema'] for r in samples}, key=str),
                'observed_lock_scopes': sorted({r['checkpoint_lock_scope'] for r in samples}, key=str)}


def frozen_production_diff(source):
    """Reconstruct the exact declared production patch, without runner helpers."""
    raw = subprocess.check_output(
        ['git', 'diff', '--binary', 'HEAD', '--', 'src', 'Cargo.toml', 'Cargo.lock'], cwd=source)
    untracked = subprocess.check_output(
        ['git', 'ls-files', '--others', '--exclude-standard', '-z', '--', 'src'], cwd=source)
    for name in sorted(filter(None, untracked.split(b'\0'))):
        extra = subprocess.run(
            ['git', 'diff', '--binary', '--no-index', '--', '/dev/null', os.fsdecode(name)],
            cwd=source, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        require(extra.returncode in (0, 1), 'cannot reconstruct untracked production patch')
        raw += extra.stdout
    return raw


def module(path):
    spec = importlib.util.spec_from_file_location('final_audit_crosscheck_runner', path)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


class SelfTests(unittest.TestCase):
    def case(self):
        return dict(kind='v1', storage_layout='shared', tasks=1, piece_kib=256, mib_per_task=64, checkpoint_timing='off')

    def fixture(self):
        return {'schema_version':2, **self.case(), 'total_verified_bytes':67108864, 'download_seconds':4.0, 'shutdown_ms':1,
                'task_results':[dict(task=0,task_id='task',verified=True,checkpoint_complete=True,verified_bytes=67108864)]}

    def test_independent_fixture_throughput(self):
        self.assertEqual(fixture_result(json.dumps(self.fixture()), self.case())['verified_mib_per_second'],16)

    def test_fixture_rejects_boolean_and_invalid_completion(self):
        for key,value in [('tasks',True),('download_seconds',True),('total_verified_bytes',1)]:
            fixture=self.fixture();fixture[key]=value
            with self.assertRaises(ValueError):fixture_result(json.dumps(fixture),self.case())
        fixture=self.fixture();fixture['task_results'][0]['checkpoint_complete']=False
        with self.assertRaises(ValueError):fixture_result(json.dumps(fixture),self.case())

    def test_json_duplicate_and_nonfinite_rejected(self):
        for raw in ['{"a":1,"a":2}','{"a":NaN}']:
            with self.assertRaises(ValueError):loads(raw)

    def test_session_sum_ignores_piece_lines(self):
        line='peer session summary failed=false accepted_bytes=8 committed_bytes=8 payload_wait_us=1 payload_io_us=2 checkpoint_wait_us=3'
        result=session_result('peer piece commit timing committed_bytes=999\n'+line+'\n'+line)
        self.assertEqual(result['committed_bytes'],16)
        self.assertEqual(result['sessions'],2)
        for bad in [line.replace('failed=false','failed=true'),line+' committed_bytes=8',line.replace('payload_io_us=2','payload_io_us=-1')]:
            with self.assertRaises(ValueError):session_result(bad)

    def test_schedule_enforces_all_pairs_and_order(self):
        case=self.case();plans=[]
        for i in range(-1,4):
            plans.append(dict(pair_index=len(plans),iteration=i,warmup=i<0,case=case,order=['before','after'] if i%2==0 else ['after','before']))
        metadata=dict(schedule=plans,formal_pairs_per_case=4,warmups_per_case_per_variant=1,checkpoint_timing='off',
                      command=['compare.py','--kinds','v1','--storage-layouts','shared','--mib','64'])
        self.assertEqual(len(checked_schedule(metadata)),5)
        for mutate in ('order','missing','duplicate'):
            copy=loads(json.dumps(metadata))
            if mutate=='order':copy['schedule'][2]['order'].reverse()
            elif mutate=='missing':copy['schedule'].pop()
            else:copy['schedule'].append(copy['schedule'][0])
            with self.assertRaises(ValueError):checked_schedule(copy)

    def test_invocation_case_product_rejects_duplicates(self):
        cases, warm, formal = declared_cases(['compare.py', '--kinds', 'v1,hybrid', '--tasks', '1,4'])
        self.assertEqual(len(cases), 8)
        self.assertEqual((warm,formal), (1,4))
        for command in [['compare.py','--tasks','1,1'], ['compare.py','--mib','4','--mib','8']]:
            with self.assertRaises(ValueError): declared_cases(command)

    def test_task_identity_and_per_task_bytes_are_strict(self):
        case = {**self.case(), 'tasks':4}
        fixture = {**self.fixture(), **case, 'total_verified_bytes':4*67108864,
                   'task_results':[dict(task=i,task_id=str(i),verified=True,checkpoint_complete=True,verified_bytes=67108864) for i in range(4)]}
        self.assertEqual(fixture_result(json.dumps(fixture),case)['verified_mib_per_second'],64)
        fixture['task_results'][3]['task_id']='0'
        with self.assertRaises(ValueError): fixture_result(json.dumps(fixture),case)
        fixture['task_results'][3]['task_id']='3'
        fixture['task_results'][3]['verified_bytes']=False
        with self.assertRaises(ValueError): fixture_result(json.dumps(fixture),case)

    def test_pair_median_is_distinct_from_median_ratio(self):
        pairs=[]
        for i,(a,b) in enumerate([(1.,4.),(10.,20.)]):
            plan=dict(case=self.case(),iteration=i,warmup=False,order=['before','after'],pair_index=i)
            pairs.append(pair_result(plan,{'before':dict(artifact_directory='a',verified_mib_per_second=a,download_seconds=1/a),
                                           'after':dict(artifact_directory='b',verified_mib_per_second=b,download_seconds=1/b)}))
        summary=paired_summary(pairs)[0]
        self.assertEqual(summary['paired_ratio_median'],3)
        self.assertAlmostEqual(summary['ratio_of_throughput_medians'],12/5.5)

    def test_frozen_diff_includes_sorted_untracked_patches(self):
        def command(argv, **kwargs):
            name = argv[-1]
            return subprocess.CompletedProcess(argv, 1, ('patch:' + name).encode(), b'')
        with patch.object(subprocess, 'check_output', side_effect=[b'tracked', b'src/z.rs\0src/a.rs\0']), \
             patch.object(subprocess, 'run', side_effect=command) as run:
            result = frozen_production_diff(Path('/tmp/frozen-source'))
        self.assertEqual(result, b'trackedpatch:src/a.rspatch:src/z.rs')
        self.assertEqual([call.args[0][-1] for call in run.call_args_list], ['src/a.rs', 'src/z.rs'])
        self.assertTrue(all(call.kwargs['cwd'] == Path('/tmp/frozen-source') for call in run.call_args_list))

    def test_frozen_diff_rejects_failed_untracked_comparison(self):
        with patch.object(subprocess, 'check_output', side_effect=[b'', b'src/a.rs\0']), \
             patch.object(subprocess, 'run', return_value=subprocess.CompletedProcess([], 2, b'', b'error')):
            with self.assertRaisesRegex(ValueError, 'untracked production patch'):
                frozen_production_diff(Path('/tmp/frozen-source'))

    def test_numeric_summary_keeps_scope_groups_and_unknown(self):
        rows=[dict(kind='v1',storage_layout='shared',checkpoint_timing='on',checkpoint_event_schema=2,
                   checkpoint_lock_scope=scope,tasks=1,piece_kib=256,warmup=False,value=None) for scope in ['mixed','global']]
        result=numeric_summary(rows,['value'])
        self.assertEqual(len(result),2)
        self.assertTrue(all(r['value'] is None for r in result))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directories',nargs='*',type=Path)
    parser.add_argument('--build-record',action='append',type=Path,default=[])
    parser.add_argument('--runner',type=Path,default=REPO/'tools/download-baseline/run.py')
    parser.add_argument('--output',type=Path)
    parser.add_argument('--warmups',type=int,default=1)
    parser.add_argument('--formal',type=int,default=4)
    parser.add_argument('--self-test',action='store_true')
    args=parser.parse_args()
    if args.self_test:
        result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(SelfTests))
        return 0 if result.wasSuccessful() else 1
    require(args.directories and args.build_record and args.output, 'need result directories, --build-record and --output')
    require(not args.output.exists(), 'output must not already exist')
    audit=Audit(module(args.runner),args.build_record,args.warmups,args.formal)
    audit.bytes(Path(__file__))
    results=[audit.directory(directory) for directory in args.directories]
    report={'status':'passed','selection':{'warmups_per_case_per_variant':args.warmups,'formal_pairs_per_case':args.formal,
             'all_scheduled_samples_retained':True,'warmups_excluded_from_statistics':True},'results':results,
             'inputs':audit.inputs,'limits':['CPU/RSS aggregates are recomputed from saved os.wait4 observations; no independent kernel accounting record exists.',
             'Payload/checkpoint correctness is the fixture report, cross-checked against committed production session bytes; deleted payload files are not reread.',
             'No aggregate()/pair_summary() from production tools is used. Production checkpoint parser is a separate schema/field conservation cross-check.',
             'Before/after source binding depends on retained build commands/logs/transplant or equivalence records, not hashes alone.',
             'All session and checkpoint waits are overlapping populations, not wall-clock shares.']}
    with args.output.open('x') as stream:json.dump(report,stream,indent=2,allow_nan=False);stream.write('\n')
    print(json.dumps({'status':'passed','directories':len(results),'samples':sum(r['samples'] for r in results),'input_files':len(audit.inputs),'output':str(args.output)}))
    return 0


if __name__=='__main__':
    raise SystemExit(main())
