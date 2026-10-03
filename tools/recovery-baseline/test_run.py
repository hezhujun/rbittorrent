import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('recovery_runner', Path(__file__).with_name('run.py'))
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)

CASE = {'kind': 'v1', 'layout': 'single', 'condition': 'complete', 'mib': 1, 'piece_kib': 256}


def fixture(command='run', root=Path('/tmp/fixture')):
    return {'schema_version': 1, 'command': command, **CASE, 'root': str(root),
            'identity': 'a' * 40, 'source_sha256': 'b' * 64, 'v1_file_view': 'file',
            'bytes': 1048576, 'payload_bytes': 1048576, 'pieces': 4,
            'expected_valid': [True] * 4, 'actual_valid': [True] * 4 if command == 'run' else None,
            'checkpoint_valid': None if command == 'run' else [True] * 4,
            'elapsed_ns': 1000 if command == 'run' else None,
            'scope': 'load_state_and_revalidate_with_required_persistence', 'verification_passed': True}


def event():
    fields = {'message': 'recovery timing', 'schema': 1, 'backend': 'v1', 'task_id': 'a' * 40,
              'operation': 'add_file', 'outcome': 'ok', 'elapsed_ns': 500,
              **dict.fromkeys(runner.PHASES, 50), **dict.fromkeys(runner.COUNTS, 0)}
    fields.update(pieces_considered=4, pieces_read=4, pieces_verified=4,
                  bytes_read=1048576, open_attempts=4, opens=4, read_attempts=4,
                  checkpoint_attempts=1, checkpoint_writes=1)
    return {'target': runner.TARGET, 'level': 'DEBUG', 'fields': fields}


class ParsingTests(unittest.TestCase):
    def load(self, value, command='run', previous=None):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'stdout.jsonl'
            path.write_text(json.dumps(value) + '\n')
            return runner.load_result(path, command, CASE, Path('/tmp/fixture'), previous)

    def test_three_process_results_and_cross_process_identity(self):
        prepared = self.load(fixture('prepare'), 'prepare')
        self.load(fixture(), previous=prepared)
        self.load(fixture('verify'), 'verify', prepared)
        changed = fixture(); changed['source_sha256'] = 'c' * 64
        with self.assertRaisesRegex(ValueError, 'changed between'):
            self.load(changed, previous=prepared)

    def test_rejects_bad_fixture_shapes_and_wrong_case(self):
        changes = [{'schema_version': True}, {'schema_version': 2}, {'kind': 'v2'},
                   {'scope': 'download'}, {'mib': 2}, {'payload_bytes': 1},
                   {'actual_valid': [1] * 4}, {'actual_valid': [True] * 3},
                   {'verification_passed': False}, {'expected_valid': [False] * 4},
                   {'elapsed_ns': float('nan')}, {'elapsed_ns': 0}, {'elapsed_ns': 1.1},
                   {'v1_file_view': 'directory'}, {'checkpoint_valid': [True] * 4},
                   {'root': '/tmp/other'}, {'source_sha256': 'invented'}]
        for change in changes:
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.load({**fixture(), **change})

    def test_all_protocols_and_padding_view_are_validated(self):
        for kind, layout, identity, view in (
            ('v1', 'single', 'a' * 40, 'file'),
            ('v1', 'multi', 'a' * 40, 'directory'),
            ('hybrid', 'single', 'a' * 40 + '-' + 'c' * 64, 'directory'),
            ('hybrid', 'multi', 'a' * 40 + '-' + 'c' * 64, 'directory'),
            ('v2', 'single', 'c' * 64, None),
            ('v2', 'multi', 'c' * 64, None),
        ):
            row = fixture(); row.update(kind=kind, layout=layout, identity=identity, v1_file_view=view)
            value = event(); value['fields'].update(task_id=identity,
                backend='v2' if kind == 'v2' else 'v1', operation='resume_v2' if kind == 'v2' else 'add_file')
            with self.subTest(kind=kind, layout=layout), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / 'out'; path.write_text(json.dumps(row))
                runner.load_result(path, 'run', {**CASE, 'kind': kind, 'layout': layout}, Path('/tmp/fixture'))
                runner.recovery_event(json.dumps(value), row, True)

    def test_duplicate_keys_multi_json_and_nonfinite_are_rejected(self):
        for text in ('{"schema":1,"schema":1}', '{"x":NaN}', '{"x":Infinity}', '{"x":-Infinity}', '{"x":1e999}'):
            with self.subTest(text=text), self.assertRaises(ValueError):
                runner.strict_json(text)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'stdout'
            path.write_text(json.dumps(fixture()) + '\n' + json.dumps(fixture()) + '\n')
            with self.assertRaisesRegex(ValueError, 'exactly one'):
                runner.load_result(path, 'run', CASE, Path('/tmp/fixture'))

    def test_accepts_one_complete_event_and_off_is_null(self):
        text = 'ordinary unrelated log\n\x1b[32m' + json.dumps(event()) + '\x1b[0m\n'
        self.assertEqual(runner.recovery_event(text, fixture(), True), event()['fields'])
        self.assertIsNone(runner.recovery_event('unrelated log', fixture(), False))
        with self.assertRaisesRegex(ValueError, 'off unexpectedly'):
            runner.recovery_event(text, fixture(), False)

    def test_rejects_missing_multiple_or_malformed_events(self):
        for text in ('', json.dumps(event()) + '\n' + json.dumps(event()),
                     'DEBUG rbittorrent::recovery_timing: recovery timing schema=1',
                     '{"target":"rbittorrent::recovery_timing","fields":{}}'):
            with self.subTest(text=text), self.assertRaises(ValueError):
                runner.recovery_event(text, fixture(), True)

    def test_rejects_failure_cancel_schema_identity_and_counter_drift(self):
        changes = [{'outcome': value} for value in ('error', 'cancelled', 'dropped')]
        changes += [{'schema': 3}, {'schema': True}, {'backend': 'v2'}, {'task_id': 'foreign'},
                    {'operation': 'resume_v2'}, {'elapsed_ns': float('inf')}, {'read_ns': -1},
                    {'read_ns': 60}, {'pieces_considered': 3}, {'pieces_invalid': 1},
                    {'pieces_verified': 3}, {'pieces_read': 5}, {'pieces_read': 3},
                    {'opens': 5}, {'read_errors': 5}, {'checkpoint_writes': 2},
                    {'bytes_read': 1048577}, {'read_ns': 1.5}]
        for change in changes:
            value = event(); value['fields'].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                runner.recovery_event(json.dumps(value), fixture(), True)
        for key in (*runner.PHASES, *runner.COUNTS):
            value = event(); del value['fields'][key]
            with self.subTest(missing=key), self.assertRaises(ValueError):
                runner.recovery_event(json.dumps(value), fixture(), True)

    def test_pipeline_schema_keeps_overlapping_work_outside_wall_partition(self):
        value = event(); value['fields'].update(schema=2, pipeline=1, pipeline_ns=500,
            **dict.fromkeys(runner.PHASES, 0), **dict.fromkeys(runner.WORK_PHASES, 400))
        parsed = runner.recovery_event(json.dumps(value), fixture(), True)
        self.assertGreater(sum(parsed[key] for key in runner.WORK_PHASES), parsed['elapsed_ns'])
        self.assertEqual(parsed['pipeline_ns'], parsed['elapsed_ns'])
        for change in ({'pipeline': True}, {'pipeline': 2}, {'pipeline': 0}, {'pipeline_ns': 501},
                       {'work_hash_ns': -1}, {'work_read_ns': float('inf')}):
            broken = {**value, 'fields': {**value['fields'], **change}}
            with self.subTest(change=change), self.assertRaises(ValueError):
                runner.recovery_event(json.dumps(broken), fixture(), True)
        for field in ('pipeline', 'pipeline_ns', *runner.WORK_PHASES):
            broken = {**value, 'fields': dict(value['fields'])}; del broken['fields'][field]
            with self.subTest(missing=field), self.assertRaises(ValueError):
                runner.recovery_event(json.dumps(broken), fixture(), True)

    def test_declared_pipeline_minimum_rejects_wrong_algorithm(self):
        serial = event(); serial['fields'].update(schema=2, pipeline=0, pipeline_ns=0,
            **dict.fromkeys(runner.WORK_PHASES, 0))
        pipelined = event(); pipelined['fields'].update(schema=2, pipeline=1, pipeline_ns=500,
            **dict.fromkeys(runner.PHASES, 0), **dict.fromkeys(runner.WORK_PHASES, 10))
        row = {**fixture(), 'piece_kib': 256}
        self.assertEqual(runner.recovery_event(json.dumps(serial), row, True, 512)['pipeline'], 0)
        for size in (512, 2048):
            self.assertEqual(runner.recovery_event(json.dumps(pipelined), {**row, 'piece_kib': size}, True, 512)['pipeline'], 1)
        with self.assertRaisesRegex(ValueError, 'pipeline mode'):
            runner.recovery_event(json.dumps(pipelined), row, True, 512)
        with self.assertRaisesRegex(ValueError, 'pipeline mode'):
            runner.recovery_event(json.dumps(serial), row, True)
        self.assertEqual(runner.recovery_event(json.dumps(event()), row, True, 512)['schema'], 1)
        self.assertIsNone(runner.recovery_event('', row, False, 512))

    def test_large_piece_fallback_is_explicit_and_work_zero(self):
        row = {**fixture(), 'piece_kib': 4096}
        value = event(); value['fields'].update(schema=2, pipeline=0, pipeline_ns=0,
            **dict.fromkeys(runner.WORK_PHASES, 0))
        self.assertEqual(runner.recovery_event(json.dumps(value), row, True)['pipeline'], 0)
        value['fields']['work_hash_ns'] = 1
        with self.assertRaisesRegex(ValueError, 'fallback'):
            runner.recovery_event(json.dumps(value), row, True)
        value = event(); value['fields']['pipeline_ns'] = 0
        with self.assertRaisesRegex(ValueError, 'schema 1'):
            runner.recovery_event(json.dumps(value), fixture(), True)

    def test_corrupt_or_missing_pieces_are_not_event_errors(self):
        result = fixture(); result['expected_valid'][0] = False
        value = event(); value['fields'].update(pieces_verified=3, pieces_invalid=1)
        self.assertEqual(runner.recovery_event(json.dumps(value), result, True)['pieces_invalid'], 1)
        value['fields'].update(pieces_read=3, bytes_read=786432, opens=3, read_attempts=3)
        self.assertEqual(runner.recovery_event(json.dumps(value), result, True)['pieces_read'], 3)


class SchedulingTests(unittest.TestCase):
    def test_abba_formal_order_is_balanced_per_case_despite_rotation(self):
        cases = [CASE, {**CASE, 'kind': 'v2'}, {**CASE, 'layout': 'multi'}]
        plans = list(runner.schedule(cases, 1, 4))
        self.assertEqual(len(plans), 15)
        for case in cases:
            formal = [row for row in plans if row['case'] == case and not row['warmup']]
            self.assertEqual([row['order'] for row in formal], [['before', 'after'], ['after', 'before']] * 2)

    def test_summary_retains_failures_and_does_not_select_warmups(self):
        plan = {'case': CASE, 'iteration': 0, 'warmup': False, 'order': ['before', 'after']}
        before = {**plan, 'variant': 'before', 'status': 'success', 'directory': 'a',
                  'elapsed_ns': 100, 'process_seconds': 1, 'cpu_seconds': 0.5, 'peak_rss_bytes': 4096}
        after = {**before, 'variant': 'after', 'directory': 'b', 'elapsed_ns': 120}
        paired = runner.pair_results(plan, [before, after])
        warmup = {**before, 'warmup': True, 'elapsed_ns': 999999}
        failed = {**before, 'status': 'failed', 'elapsed_ns': None, 'iteration': 1}
        summary = runner.summarize([before, after, warmup, failed], [paired], 4)
        self.assertFalse(summary['data_valid'])
        self.assertEqual(summary['failed_samples'], 1)
        self.assertEqual(summary['groups'][0]['variants']['before']['elapsed_ns']['median'], 100)
        self.assertEqual(summary['groups'][0]['paired_ratios']['elapsed_ns_after_over_before']['median'], 1.2)
        with self.assertRaises(ValueError):
            runner.pair_results(plan, [before, failed])
        with self.assertRaises(ValueError):
            runner.pair_results(plan, [before, {**after, 'iteration': 9}])

    def test_units_and_unknown_platform(self):
        self.assertEqual(runner.peak_rss_bytes(7, 'Darwin'), 7)
        self.assertEqual(runner.peak_rss_bytes(7, 'Linux'), 7168)
        with self.assertRaises(ValueError):
            runner.peak_rss_bytes(7, 'Unknown')

    def test_pipeline_minimum_cli_defaults_bounds_and_invalid_values(self):
        base = ['--binary', '/tmp/binary', '--source-root', '/tmp/repo', '--output', '/tmp/out']
        self.assertEqual(runner.parse_args(base).pipeline_min_kib, 1)
        for value in (1, 512, 2048):
            self.assertEqual(runner.parse_args(base + ['--pipeline-min-kib', str(value)]).pipeline_min_kib, value)
        for value in ('0', '-1', '3', '4096', '1.5'):
            with self.subTest(value=value), self.assertRaises(SystemExit):
                runner.parse_args(base + ['--pipeline-min-kib', value])

    def test_cli_rejects_incomplete_comparisons_and_invalid_sizes(self):
        base = ['--binary', '/tmp/binary', '--source-root', '/tmp/repo', '--output', '/tmp/out']
        for extra in (['--comparison', 'baseline'], ['--baseline-binary', '/tmp/old'], ['--mib', '0'],
                      ['--piece-kib', '17'], ['--pairs', '0'], ['--timeout', 'nan'], ['--kinds', 'v1', 'v1']):
            with self.subTest(extra=extra), self.assertRaises(SystemExit):
                runner.parse_args(base + extra)


class ProvenanceAndOrchestrationTests(unittest.TestCase):
    def test_fingerprint_covers_untracked_source_harness_and_binary(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            subprocess.run(['git', 'init', '--quiet', str(root)], check=True)
            subprocess.run(['git', '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
                            'commit', '--quiet', '--allow-empty', '-m', 'fixture'], cwd=root, check=True)
            (root / 'examples').mkdir(); (root / 'src').mkdir()
            (root / 'examples/recovery_baseline.rs').write_text('// fixture')
            (root / 'src/untracked.rs').write_text('// before')
            binary = root / 'binary'; binary.write_bytes(b'binary')
            first, _ = runner.source_fingerprint(root, binary)
            self.assertIn('src/untracked.rs', first['source_files'])
            (root / 'src/untracked.rs').write_text('// after')
            second, _ = runner.source_fingerprint(root, binary)
            self.assertNotEqual(first['source_sha256'], second['source_sha256'])
            binary.write_bytes(b'changed binary')
            third, _ = runner.source_fingerprint(root, binary)
            self.assertNotEqual(second['binary_sha256'], third['binary_sha256'])

    def test_baseline_rejects_identical_binary_for_different_source_contents(self):
        before = {'source_sha256': 'a' * 64, 'binary_sha256': 'c' * 64}
        after = {'source_sha256': 'b' * 64, 'binary_sha256': 'c' * 64}
        with self.assertRaisesRegex(ValueError, 'provenance error.*binary SHA256 is identical'):
            runner.validate_binary_provenance('baseline', {'before': before, 'after': after})
        runner.validate_binary_provenance('timing', {'before': before, 'after': before})
        runner.validate_binary_provenance('baseline', {'before': before, 'after': before})
        runner.validate_binary_provenance('baseline', {'before': before, 'after': {**after, 'binary_sha256': 'd' * 64}})

    def test_stale_binary_fails_before_prepare_and_records_both_provenances(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); binary = root / 'binary'; binary.write_bytes(b'same binary')
            output = root / 'results'
            before = {'source_sha256': 'a' * 64, 'binary_sha256': runner.digest(binary)}
            after = {'source_sha256': 'b' * 64, 'binary_sha256': runner.digest(binary)}
            with patch.object(runner, 'source_fingerprint', side_effect=[(after, b'new diff'), (before, b'')]), patch.object(runner, 'measure') as measure:
                with self.assertRaisesRegex(ValueError, 'provenance error'):
                    runner.main(['--binary', str(binary), '--source-root', str(root), '--output', str(output),
                                 '--comparison', 'baseline', '--baseline-binary', str(binary), '--baseline-source-root', str(root)])
                measure.assert_not_called()
            failure = json.loads((output / 'failure.json').read_text())
            self.assertIn('binary SHA256 is identical', failure['reason'])
            self.assertEqual(failure['provenance'], {'before': before, 'after': after})
            self.assertFalse((output / 'results.jsonl').exists())

    def test_last_pair_cleanup_failure_invalidates_complete_data(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary); binary = root / 'binary'; binary.write_bytes(b'fixture')
            output = root / 'results'
            proof = {'source_files': {'examples/recovery_baseline.rs': 'a' * 64}}
            def measure(binary, path, case, timing, timeout, pipeline_min_kib=1, blocking_read_max_kib=16, cache_mode="warm"):
                return {'elapsed_ns': 1000, 'process_seconds': .001, 'cpu_seconds': .001,
                        'peak_rss_bytes': 1024, 'fixture': fixture(root=path / 'fixture'), 'recovery_event': None}
            with patch.object(runner, 'source_fingerprint', return_value=(proof, b'')), patch.object(runner, 'measure', side_effect=measure), \
                 patch.object(runner, 'payload_discard_plan', return_value={}), patch.object(runner, 'discard_verified_payload', side_effect=OSError('unlink failed')):
                with self.assertRaisesRegex(OSError, 'unlink failed'):
                    runner.main(['--binary', str(binary), '--source-root', str(root), '--output', str(output),
                                 '--kinds', 'v1', '--layouts', 'single', '--conditions', 'complete', '--mib', '1',
                                 '--warmup-pairs', '0', '--pairs', '1', '--discard-verified-payload'])
            summary = json.loads((output / 'summary.json').read_text())
            self.assertFalse(summary['data_valid'])
            self.assertFalse(summary['completed'])
            self.assertEqual(summary['observed_samples'], summary['planned_samples'])
            self.assertEqual(summary['failed_samples'], 0)
            self.assertEqual(summary['groups'][0]['paired_samples'], 1)
            self.assertEqual(len((output / 'pairs.jsonl').read_text().splitlines()), 1)
            self.assertEqual(json.loads((output / 'failure.json').read_text())['message'], 'unlink failed')

    def test_discard_flag_never_cleans_either_member_of_a_failed_pair(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary); binary = root / 'binary'; binary.write_bytes(b'fixture')
            proof = {'source_files': {'examples/recovery_baseline.rs': 'a' * 64}}
            calls = []
            def measure(binary, path, case, timing, timeout, pipeline_min_kib=1, blocking_read_max_kib=16, cache_mode="warm"):
                self.assertEqual(pipeline_min_kib, 512)
                calls.append(path)
                if len(calls) == 2:
                    raise ValueError('independent verify failed')
                return {'elapsed_ns': 1000, 'process_seconds': .001, 'cpu_seconds': .001,
                        'peak_rss_bytes': 1024, 'fixture': fixture(root=path / 'fixture'), 'recovery_event': None}
            with patch.object(runner, 'source_fingerprint', return_value=(proof, b'')), patch.object(runner, 'measure', side_effect=measure), \
                 patch.object(runner, 'payload_discard_plan', side_effect=lambda row: row['directory']) as plans, patch.object(runner, 'discard_verified_payload') as discard:
                code = runner.main(['--binary', str(binary), '--source-root', str(root), '--output', str(root / 'results'),
                                    '--kinds', 'v1', '--layouts', 'single', '--conditions', 'complete', '--mib', '1',
                                    '--warmup-pairs', '0', '--pairs', '2', '--discard-verified-payload', '--pipeline-min-kib', '512'])
            self.assertEqual(code, 1)
            self.assertEqual([call.args[0]['directory'] for call in plans.call_args_list], list(map(str, calls[2:])))
            self.assertEqual(discard.call_count, 2)

    def test_main_preserves_failed_sample_and_finishes_fixed_schedule(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); binary = root / 'binary'; binary.write_bytes(b'fixture')
            output = root / 'results'
            proof = {'source_files': {'examples/recovery_baseline.rs': 'a' * 64}}
            calls = []
            def measure(binary, path, case, timing, timeout, pipeline_min_kib=1, blocking_read_max_kib=16, cache_mode="warm"):
                self.assertEqual(pipeline_min_kib, 512)
                calls.append(path)
                if len(calls) == 1:
                    raise ValueError('fixture failure preserved')
                return {'elapsed_ns': 1000, 'process_seconds': 0.001, 'cpu_seconds': 0.001,
                        'peak_rss_bytes': 1024, 'fixture': fixture(root=path / 'fixture'), 'recovery_event': None}
            with patch.object(runner, 'source_fingerprint', return_value=(proof, b'')), patch.object(runner, 'measure', side_effect=measure):
                code = runner.main(['--binary', str(binary), '--source-root', str(root), '--output', str(output),
                                    '--kinds', 'v1', '--layouts', 'single', '--conditions', 'complete',
                                    '--mib', '1', '--warmup-pairs', '0', '--pairs', '2', '--pipeline-min-kib', '512'])
            self.assertEqual(code, 1)
            self.assertEqual(len(set(calls)), 4)
            rows = [json.loads(line) for line in (output / 'results.jsonl').read_text().splitlines()]
            self.assertEqual([row['status'] for row in rows], ['failed', 'success', 'success', 'success'])
            summary = json.loads((output / 'summary.json').read_text())
            self.assertFalse(summary['data_valid'])
            self.assertTrue(summary['completed'])
            self.assertEqual(json.loads((output / 'metadata.json').read_text())['pipeline_min_kib'], 512)
            self.assertEqual(summary['observed_samples'], 4)
            self.assertEqual(summary['groups'][0]['paired_samples'], 1)


class PayloadRetentionTests(unittest.TestCase):
    def prepared(self, directory):
        root = directory / 'fixture'; (root / 'download').mkdir(parents=True)
        source = root / 'source.torrent'; source.write_bytes(b'fixture source')
        payload = root / 'download/file-0.bin'; payload.write_bytes(b'x' * 1048576)
        proof = fixture(root=root); proof['source_sha256'] = runner.digest(source)
        manifest = {**proof, 'payloads': [{'relative_path': 'download/file-0.bin', 'length': 1048576, 'sha256': runner.digest(payload)}]}
        runner.write_json(root / 'fixture.json', manifest)
        (root / 'download/state.json').write_text('retained checkpoint')
        for command in ('prepare', 'run', 'verify'):
            location = directory / command; location.mkdir()
            row = fixture(command, root); row['source_sha256'] = proof['source_sha256']
            (location / 'stdout.jsonl').write_text(json.dumps(row) + '\n')
            runner.write_json(location / 'resources.json', {'exit_code': 0, 'timed_out': False, 'interrupted': False})
            (location / 'stderr.log').write_text('')
        return {'status': 'success', 'independent_verification_passed': True,
                'directory': str(directory), 'case': CASE, 'fixture': proof}

    def test_discards_only_exact_verified_payload_and_keeps_evidence(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary).resolve(); row = self.prepared(directory)
            plan = runner.payload_discard_plan(row)
            self.assertIn('fixture/fixture.json', plan['retained_evidence_sha256'])
            self.assertIn('verify/stdout.jsonl', plan['retained_evidence_sha256'])
            self.assertNotIn('fixture/download/file-0.bin', plan['retained_evidence_sha256'])
            runner.discard_verified_payload(plan)
            self.assertFalse((directory / 'fixture/download/file-0.bin').exists())
            for name in ('fixture.json', 'source.torrent', 'download/state.json'):
                self.assertTrue((directory / 'fixture' / name).exists())
            result = json.loads((directory / 'payload-retention.json').read_text())
            self.assertEqual(result['status'], 'complete')
            self.assertEqual(result['deleted'], ['download/file-0.bin'])
            self.assertEqual(result['payloads'][0]['length'], 1048576)

    def test_failed_or_unverified_sample_never_gets_deletion_plan(self):
        for changes in ({'status': 'failed'}, {'independent_verification_passed': False}):
            with tempfile.TemporaryDirectory() as temporary:
                directory = Path(temporary).resolve(); row = self.prepared(directory)
                with self.assertRaises(ValueError):
                    runner.payload_discard_plan({**row, **changes})
                self.assertTrue((directory / 'fixture/download/file-0.bin').exists())

    def test_path_traversal_symlink_and_changed_length_are_rejected(self):
        for corruption in ('path', 'symlink', 'length'):
            with self.subTest(corruption=corruption), tempfile.TemporaryDirectory() as temporary:
                directory = Path(temporary).resolve(); row = self.prepared(directory)
                payload = directory / 'fixture/download/file-0.bin'
                if corruption == 'path':
                    file = directory / 'fixture/fixture.json'; data = json.loads(file.read_text())
                    data['payloads'][0]['relative_path'] = '../outside.bin'; runner.write_json(file, data)
                elif corruption == 'symlink':
                    payload.rename(directory / 'outside.bin'); payload.symlink_to(directory / 'outside.bin')
                else:
                    payload.write_bytes(b'changed')
                with self.assertRaises(ValueError):
                    runner.payload_discard_plan(row)
                self.assertTrue(payload.exists())

    def test_changed_payload_after_plan_refuses_unlink(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary).resolve(); row = self.prepared(directory)
            plan = runner.payload_discard_plan(row)
            payload = directory / 'fixture/download/file-0.bin'; payload.write_bytes(b'changed')
            with self.assertRaises(ValueError):
                runner.discard_verified_payload(plan)
            self.assertTrue(payload.exists())
            self.assertEqual(json.loads((directory / 'payload-retention.json').read_text())['status'], 'failed')


@unittest.skipUnless(sys.platform in ('darwin', 'linux'), 'Unix resource accounting')
class ProcessTests(unittest.TestCase):
    def test_process_accounting_and_nonzero_exit_preserve_raw_logs(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'child'
            result = runner.run_child([sys.executable, '-c', 'import sys;print("raw");print("error",file=sys.stderr);sys.exit(7)'], path, 5)
            self.assertEqual(result['exit_code'], 7)
            self.assertFalse(result['timed_out'])
            self.assertGreater(result['process_seconds'], 0)
            self.assertGreater(result['peak_rss_bytes'], 0)
            self.assertEqual((path / 'stdout.jsonl').read_text().strip(), 'raw')
            self.assertEqual((path / 'stderr.log').read_text().strip(), 'error')
            with self.assertRaises(ValueError):
                runner.successful(result)

    def test_timeout_kills_only_own_process_group_and_reaps_child(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'child'
            real_killpg = os.killpg
            with patch.object(runner.os, 'killpg', wraps=real_killpg) as kill:
                result = runner.run_child([sys.executable, '-c', 'import time;time.sleep(60)'], path, 0.05)
            self.assertTrue(result['timed_out'])
            self.assertEqual(result['exit_code'], -9)
            kill.assert_called_once()
            pid = kill.call_args.args[0]
            self.assertNotEqual(pid, os.getpgrp())
            with self.assertRaises(ChildProcessError):
                os.waitpid(pid, os.WNOHANG)

    def test_cancellation_kills_and_reaps_owned_child(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'child'
            real_wait = runner.threading.Event.wait
            real_killpg = os.killpg
            raised = False
            def wait(event, timeout=None):
                nonlocal raised
                # Thread.start also waits on an Event, with timeout=None.
                if timeout == 5 and not raised:
                    raised = True
                    raise KeyboardInterrupt()
                return real_wait(event, timeout)
            with patch.object(runner.threading.Event, 'wait', wait), patch.object(runner.os, 'killpg', wraps=real_killpg) as kill:
                with self.assertRaises(KeyboardInterrupt):
                    runner.run_child([sys.executable, '-c', 'import time;time.sleep(60)'], path, 5)
            kill.assert_called_once()
            self.assertTrue(json.loads((path / 'resources.json').read_text())['interrupted'])
            with self.assertRaises(ChildProcessError):
                os.waitpid(kill.call_args.args[0], os.WNOHANG)

    def test_prepare_and_verify_do_not_enter_measured_resources(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            def child(command, destination, timeout):
                destination.mkdir()
                row = fixture(command[1], path / 'fixture')
                (destination / 'stdout.jsonl').write_text(json.dumps(row) + '\n')
                (destination / 'stderr.log').write_text('')
                cpu = {'prepare': 99, 'run': 2, 'verify': 88}[command[1]]
                return {'exit_code': 0, 'timed_out': False, 'interrupted': False,
                        'cpu_user_seconds': cpu, 'cpu_system_seconds': 1,
                        'process_seconds': cpu, 'peak_rss_bytes': cpu * 1024}
            with patch.object(runner, 'run_child', side_effect=child) as calls:
                result = runner.measure(Path('/tmp/fake'), path, CASE, 'off', 5)
            self.assertEqual([item.args[0][1] for item in calls.call_args_list], ['prepare', 'run', 'verify'])
            self.assertEqual(result['cpu_seconds'], 3)
            self.assertEqual(result['process_seconds'], 2)
            self.assertTrue(result['independent_verification_passed'])





class SchemaThreeTests(unittest.TestCase):
    def fields(self, **changes):
        value = event()['fields']
        value.update(schema=3, pipeline=1, pipeline_ns=100, elapsed_ns=600,
                     **dict.fromkeys(runner.WORK_PHASES, 0))
        value.update(work_read_ns=70, work_hash_ns=40, hash_jobs=4,
                     hash_queue_ns=8, hash_queue_max_ns=3,
                     hash_observe_ns=12, hash_observe_max_ns=4,
                     hash_run_max_ns=15, hash_lifecycle_ns=60)
        value.update(changes)
        return value

    def parse(self, fields, proof=None):
        return runner.recovery_event(json.dumps({'target': runner.TARGET, 'level': 'DEBUG', 'fields': fields}), proof or fixture(), True)

    def test_valid_lifecycle_is_nested_and_not_added_to_wall(self):
        row = self.parse(self.fields())
        self.assertEqual(row['hash_lifecycle_ns'], 60)
        self.assertGreater(row['work_read_ns'] + row['hash_lifecycle_ns'], row['pipeline_ns'])
        for old_schema in (1, 2):
            value = event()['fields']
            if old_schema == 2:
                value.update(schema=2, pipeline=1, pipeline_ns=100, elapsed_ns=600,
                             **dict.fromkeys(runner.WORK_PHASES, 0))
            self.parse(value)
            value['hash_jobs'] = 0
            with self.assertRaises(ValueError):
                self.parse(value)

    def test_missing_jobs_and_serial_zero(self):
        missing = {**fixture(), 'condition': 'missing', 'expected_valid': [False] * 4}
        self.parse(self.fields(pieces_read=0, pieces_verified=0, pieces_invalid=4,
                   work_hash_ns=0, hash_jobs=0, hash_queue_ns=0, hash_queue_max_ns=0,
                   hash_observe_ns=0, hash_observe_max_ns=0, hash_run_max_ns=0, hash_lifecycle_ns=0), missing)
        serial = self.fields(pipeline=0, pipeline_ns=0, elapsed_ns=500,
                            **dict.fromkeys(runner.WORK_PHASES, 0), **dict.fromkeys(runner.HASH_FIELDS, 0))
        self.parse(serial, {**fixture(), 'piece_kib': 4096})
        serial['hash_jobs'] = 1
        with self.assertRaises(ValueError):
            self.parse(serial, {**fixture(), 'piece_kib': 4096})

    def test_rejects_each_missing_bad_numeric_and_inconsistent_new_field(self):
        for key in runner.HASH_FIELDS:
            for value in (None, True, -1, 2**64, 1.5):
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    self.parse(self.fields(**{key: value}))
            value = self.fields(); del value[key]
            with self.subTest(missing=key), self.assertRaises(ValueError):
                self.parse(value)
        for change in (dict(hash_jobs=3), dict(hash_lifecycle_ns=61),
                       dict(hash_queue_max_ns=9), dict(hash_queue_max_ns=1),
                       dict(hash_observe_max_ns=13), dict(hash_run_max_ns=41),
                       dict(work_read_ns=101), dict(hash_lifecycle_ns=101, hash_observe_ns=53, hash_observe_max_ns=20),
                       dict(hash_jobs=0)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.parse(self.fields(**change))




class SchemaFourTests(unittest.TestCase):
    def parse(self, fields, proof=None):
        return runner.recovery_event(json.dumps({'target': runner.TARGET, 'level': 'DEBUG', 'fields': fields}),
                                     proof or fixture(), True, blocking_read_max_kib=2048)

    def fields(self, **changes):
        value = SchemaThreeTests().fields(schema=4, read_mode='blocking_piece',
                    read_jobs=4, read_prepare_ns=4, read_queue_ns=5,
                    read_run_ns=72, read_observe_ns=3, read_lifecycle_ns=80)
        value.update(changes)
        return value

    def test_blocking_piece_read_lifecycle_and_overlapping_hash(self):
        value = self.parse(self.fields())
        self.assertEqual(value['read_jobs'], value['pieces_considered'])
        self.assertEqual(value['read_lifecycle_ns'], value['read_queue_ns'] + value['read_run_ns'] + value['read_observe_ns'])
        self.assertGreater(value['read_lifecycle_ns'] + value['hash_lifecycle_ns'], value['pipeline_ns'])
        self.assertLess(value['work_read_ns'], value['read_run_ns'])

    def test_missing_read_is_still_a_job_and_serial_is_zero(self):
        missing = {**fixture(), 'condition': 'missing', 'expected_valid': [False] * 4}
        value = self.fields(pieces_read=0, pieces_verified=0, pieces_invalid=4, bytes_read=0,
                           work_hash_ns=0, **dict.fromkeys(runner.HASH_FIELDS, 0))
        self.assertEqual(self.parse(value, missing)['read_jobs'], 4)
        serial = self.fields(pipeline=0, pipeline_ns=0, elapsed_ns=500, read_mode='serial',
                            **dict.fromkeys(runner.WORK_PHASES, 0), **dict.fromkeys(runner.HASH_FIELDS, 0),
                            **dict.fromkeys(runner.READ_FIELDS, 0))
        self.parse(serial, {**fixture(), 'piece_kib': 4096})
        for change in ({'read_jobs': 1}, {'read_prepare_ns': 1}, {'read_mode': 'blocking_piece'}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.parse({**serial, **change}, {**fixture(), 'piece_kib': 4096})

    def test_read_fields_are_required_u64_and_consistent(self):
        for key in runner.READ_FIELDS:
            value=self.fields();del value[key]
            with self.subTest(missing=key), self.assertRaises(ValueError):self.parse(value)
            for bad in (None, True, -1, 2**64, 1.5, '5'):
                with self.subTest(key=key, bad=bad), self.assertRaises(ValueError):
                    self.parse(self.fields(**{key:bad}))
        for change in ({'read_mode': None}, {'read_mode': 'async'}, {'read_mode': 'serial'},
                       {'read_mode': True}, {'read_jobs': 3}, {'read_jobs': 5},
                       {'read_lifecycle_ns': 81}, {'read_prepare_ns': 21},
                       {'read_run_ns': 69, 'read_lifecycle_ns': 77}, {'read_jobs': 0}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.parse(self.fields(**change))
        value=self.fields();del value['read_mode']
        with self.assertRaises(ValueError):self.parse(value)

    def test_historical_schemas_reject_all_new_read_fields(self):
        for schema in (1,2,3):
            value=event()['fields'] if schema==1 else SchemaThreeTests().fields(schema=schema)
            if schema==2:
                for name in runner.HASH_FIELDS:del value[name]
            self.parse(value)
            for name in ('read_mode', *runner.READ_FIELDS):
                with self.subTest(schema=schema,field=name), self.assertRaises(ValueError):
                    self.parse({**value,name:'blocking_piece' if name=='read_mode' else 0})

    def test_summary_mode_null_history_and_mixed_mode_rejection(self):
        plan=dict(case=CASE,iteration=0,warmup=False,order=['before','after'])
        before=dict(plan,variant='before',status='success',directory='a',elapsed_ns=1000,
                    process_seconds=.1,cpu_seconds=.01,peak_rss_bytes=100,recovery_event=None)
        after=dict(before,variant='after',directory='b',recovery_event=self.fields())
        pair=runner.pair_results(plan,[before,after])
        result=runner.summarize([before,after],[pair],2)
        self.assertIsNone(result['groups'][0]['variants']['before']['recovery_event'])
        diagnostic=result['groups'][0]['variants']['after']['recovery_event']
        self.assertEqual(diagnostic['read_mode'],'blocking_piece')
        self.assertEqual(diagnostic['read_jobs']['median'],4)
        historic=dict(after,recovery_event=SchemaThreeTests().fields())
        old=runner.summarize([before,historic],[pair],2)['groups'][0]['variants']['after']['recovery_event']
        self.assertIsNone(old['read_mode']);self.assertIsNone(old['read_jobs'])
        for event in (self.fields(read_mode='serial'),SchemaThreeTests().fields()):
            with self.assertRaises(ValueError):
                runner.summarize([before,after,dict(after,recovery_event=event)],[pair],3)




class NarrowBlockingReadTests(unittest.TestCase):
    def parse(self, fields, piece_kib, maximum=16, minimum=1):
        return runner.recovery_event(json.dumps({'target':runner.TARGET,'level':'DEBUG','fields':fields}),
                    {**fixture(),'piece_kib':piece_kib},True,minimum,maximum)

    def test_three_modes_follow_declared_piece_geometry(self):
        blocking=SchemaFourTests().fields()
        async_read={**blocking,'read_mode':'async_piece',**dict.fromkeys(runner.READ_FIELDS,0)}
        self.assertEqual(self.parse(blocking,16)['read_mode'],'blocking_piece')
        for size in (32,256,2048):
            self.assertEqual(self.parse(async_read,size)['read_mode'],'async_piece')
            with self.assertRaises(ValueError):self.parse(blocking,size)
        with self.assertRaises(ValueError):self.parse(async_read,16)
        serial={**blocking,'read_mode':'serial','pipeline':0,'pipeline_ns':0,'elapsed_ns':500,
                **dict.fromkeys(runner.READ_FIELDS,0),**dict.fromkeys(runner.HASH_FIELDS,0),**dict.fromkeys(runner.WORK_PHASES,0)}
        self.assertEqual(self.parse(serial,4096)['read_mode'],'serial')
        self.assertEqual(self.parse(serial,16,minimum=512)['read_mode'],'serial')
        # Historical broad schema 4 requires its explicitly declared upper bound.
        self.assertEqual(self.parse(blocking,256,maximum=2048)['read_mode'],'blocking_piece')
        with self.assertRaises(ValueError):self.parse(async_read,256,maximum=2048)

    def test_async_requires_zero_read_fields_but_keeps_await_work_and_hash(self):
        value={**SchemaFourTests().fields(),'read_mode':'async_piece',**dict.fromkeys(runner.READ_FIELDS,0)}
        event=self.parse(value,256)
        self.assertEqual(event['work_read_ns'],70)
        self.assertEqual(event['hash_jobs'],4)
        for field in runner.READ_FIELDS:
            with self.subTest(field=field),self.assertRaises(ValueError):
                self.parse({**value,field:1},256)

    def test_blocking_bound_cli_declaration_defaults_and_invalid_values(self):
        base=['--binary','/tmp/bin','--source-root','/tmp/src','--output','/tmp/out']
        self.assertEqual(runner.parse_args(base).blocking_read_max_kib,16)
        for value in (1,16,32,2048):
            self.assertEqual(runner.parse_args(base+['--blocking-read-max-kib',str(value)]).blocking_read_max_kib,value)
        for value in ('0','-1','3','4096','1.5'):
            with self.subTest(value=value),self.assertRaises(SystemExit):
                runner.parse_args(base+['--blocking-read-max-kib',value])

    def test_main_records_and_passes_declared_blocking_bound(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary);binary=root/'bin';binary.write_bytes(b'fixture')
            proof={'source_files':{'examples/recovery_baseline.rs':'a'*64}}
            def measure(binary,path,case,timing,timeout,pipeline_min_kib=1,blocking_read_max_kib=16, cache_mode="warm"):
                self.assertEqual(blocking_read_max_kib,32)
                return dict(elapsed_ns=1000,process_seconds=.001,cpu_seconds=.001,peak_rss_bytes=1024,
                            fixture=fixture(root=path/'fixture'),recovery_event=None)
            with patch.object(runner,'source_fingerprint',return_value=(proof,b'')),patch.object(runner,'measure',side_effect=measure):
                code=runner.main(['--binary',str(binary),'--source-root',str(root),'--output',str(root/'out'),
                    '--kinds','v1','--layouts','single','--conditions','complete','--mib','1','--warmup-pairs','0','--pairs','1',
                    '--blocking-read-max-kib','32'])
            self.assertEqual(code,0)
            self.assertEqual(json.loads((root/'out/metadata.json').read_text())['blocking_read_max_kib'],32)


class WaitStatusTests(unittest.TestCase):
    def test_python38_normal_exit_decoding(self):
        with patch.object(runner.os, 'waitstatus_to_exitcode', side_effect=AssertionError('Python 3.9 API'), create=True):
            for code in (0, 1, 37, 255):
                self.assertEqual(runner.decode_wait_status(code << 8), code)

    def test_signal_exit_and_core_dump_decoding(self):
        for signum in (runner.signal.SIGTERM, runner.signal.SIGKILL, runner.signal.SIGINT):
            for core_bit in (0, 0x80):
                self.assertEqual(runner.decode_wait_status(int(signum) | core_bit), -int(signum))

    def test_stopped_continued_and_invalid_status_rejected(self):
        for status in (0x7f, (int(runner.signal.SIGSTOP) << 8) | 0x7f, 0xffff, -1, 0x10000, True, None, '0', 0.0):
            with self.subTest(status=status), self.assertRaises(ValueError):
                runner.decode_wait_status(status)


class FakeCacheProbe:
    page_size = 4096

    def __init__(self, residual=False):
        self.evicted = set()
        self.residual = residual
        self.advice = []

    def snapshot(self, fd, length):
        pages = (length + self.page_size - 1) // self.page_size
        return dict(total_pages=pages, resident_pages=1 if self.residual else (0 if fd in self.evicted else pages),
                    observed_monotonic_ns=runner.time.monotonic_ns())

    def evict(self, fd, length):
        self.advice.append((fd, length)); self.evicted.add(fd)


class ColdCacheTests(unittest.TestCase):
    def prepared(self, directory):
        return PayloadRetentionTests().prepared(directory)['fixture']

    def test_default_warm_cli_and_linux_only_cold(self):
        base=['--binary','/tmp/bin','--source-root','/tmp/src','--output','/tmp/new']
        self.assertEqual(runner.parse_args(base).cache_mode, 'warm')
        with patch.object(runner.platform, 'system', return_value='Linux'):
            self.assertEqual(runner.parse_args(base+['--cache-mode','cold']).cache_mode, 'cold')
        with patch.object(runner.platform, 'system', return_value='Darwin'), self.assertRaises(SystemExit):
            runner.parse_args(base+['--cache-mode','cold'])
        with self.assertRaises(SystemExit): runner.parse_args(base+['--cache-mode','partial'])

    def test_stream_digest_supports_python38_without_file_digest(self):
        import hashlib
        with tempfile.TemporaryDirectory() as temporary:
            path=Path(temporary)/'bytes';path.write_bytes(b'x'*1048577)
            with patch.object(runner.hashlib, 'file_digest', side_effect=AssertionError('3.11 API'), create=True):
                self.assertEqual(runner.digest(path), hashlib.sha256(path.read_bytes()).hexdigest())

    def test_fsync_advice_and_zero_residency_receipt_bound_to_fixture(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory=Path(temporary).resolve();proof=self.prepared(directory);probe=FakeCacheProbe()
            with patch.object(runner,'LinuxCacheProbe',return_value=probe), patch.object(runner.os,'fsync') as sync:
                sha=runner.prepare_cold_cache(directory,proof)
            receipt=json.loads((directory/'cache-preparation.json').read_text()); item=receipt['payloads'][0]
            self.assertEqual(receipt['status'],'complete');self.assertEqual(sync.call_count,1)
            self.assertEqual(sha,runner.digest(directory/'cache-preparation.json'))
            self.assertEqual(receipt['fixture_manifest_sha256'],runner.digest(directory/'fixture/fixture.json'))
            self.assertEqual(item['before']['resident_pages'],256);self.assertEqual(item['after']['resident_pages'],0)
            self.assertLessEqual(item['advice_completed_monotonic_ns'],item['after']['observed_monotonic_ns'])
            with self.assertRaises(OSError):os.fstat(probe.advice[0][0])
            row=dict(status='success',independent_verification_passed=True,directory=str(directory),case=CASE,fixture=proof,
                     cache_mode='cold',cache_preparation_sha256=sha)
            self.assertEqual(runner.payload_discard_plan(row)['retained_evidence_sha256']['cache-preparation.json'],sha)

    def test_partial_last_pages_are_covered_and_all_after_checks_follow_eviction(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory=Path(temporary).resolve();proof=self.prepared(directory)
            proof.update(kind='v2',layout='multi')
            root=directory/'fixture';lengths=[1048576//2+123,1048576-(1048576//2+123)]
            payloads=[]
            for index,length in enumerate(lengths):
                path=root/f'download/file-{index}.bin';path.write_bytes(b'x'*length)
                payloads.append(dict(relative_path=f'download/file-{index}.bin',length=length,sha256=runner.digest(path)))
            runner.write_json(root/'fixture.json',dict(proof,payloads=payloads))
            probe=FakeCacheProbe()
            with patch.object(runner,'LinuxCacheProbe',return_value=probe),patch.object(runner.os,'fsync'):
                runner.prepare_cold_cache(directory,proof)
            rows=json.loads((directory/'cache-preparation.json').read_text())['payloads']
            self.assertEqual([entry[1] for entry in probe.advice],[129*4096,128*4096])
            self.assertGreaterEqual(min(row['after']['observed_monotonic_ns'] for row in rows),max(row['advice_completed_monotonic_ns'] for row in rows))

    def test_missing_payload_is_never_opened_or_flushed(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory=Path(temporary).resolve();proof=self.prepared(directory);proof['condition']='missing'
            root=directory/'fixture';(root/'download/file-0.bin').unlink()
            manifest=json.loads((root/'fixture.json').read_text());manifest['condition']='missing';manifest['payloads'][0]['sha256']=None
            runner.write_json(root/'fixture.json',manifest)
            with patch.object(runner,'LinuxCacheProbe',return_value=FakeCacheProbe()),patch.object(runner,'open_cache_payload') as opened,patch.object(runner.os,'fsync') as sync:
                runner.prepare_cold_cache(directory,proof)
            opened.assert_not_called();sync.assert_not_called()
            item=json.loads((directory/'cache-preparation.json').read_text())['payloads'][0]
            self.assertTrue(item['missing']);self.assertIsNone(item['before']);self.assertIsNone(item['after'])

    def test_residency_and_syscall_failures_retain_failed_receipts_and_close_fds(self):
        for failure in ('resident','fsync','advice','mincore'):
            with self.subTest(failure=failure),tempfile.TemporaryDirectory() as temporary:
                directory=Path(temporary).resolve();proof=self.prepared(directory);probe=FakeCacheProbe(residual=failure=='resident')
                if failure=='advice':probe.evict=lambda *args: (_ for _ in ()).throw(OSError('advice rejected'))
                if failure=='mincore':probe.snapshot=lambda *args: (_ for _ in ()).throw(OSError('mincore rejected'))
                with patch.object(runner,'LinuxCacheProbe',return_value=probe),patch.object(runner.os,'fsync',side_effect=OSError('fsync rejected') if failure=='fsync' else None):
                    with self.assertRaises((ValueError,OSError)):runner.prepare_cold_cache(directory,proof)
                receipt=json.loads((directory/'cache-preparation.json').read_text())
                self.assertEqual(receipt['status'],'failed');self.assertIn('error',receipt)
                self.assertTrue((directory/'fixture/download/file-0.bin').exists())
                for fd,_ in probe.advice:
                    with self.assertRaises(OSError):os.fstat(fd)

    def test_unsafe_or_shared_payloads_rejected_before_any_fsync(self):
        for corruption in ('symlink','parent_symlink','hardlink','length','path','fifo'):
            with self.subTest(corruption=corruption),tempfile.TemporaryDirectory() as temporary:
                directory=Path(temporary).resolve();proof=self.prepared(directory);root=directory/'fixture'
                path=root/'download/file-0.bin'
                if corruption=='symlink':path.rename(directory/'outside');path.symlink_to(directory/'outside')
                elif corruption=='parent_symlink':(root/'download').rename(directory/'outside');(root/'download').symlink_to(directory/'outside')
                elif corruption=='hardlink':os.link(path,directory/'outside')
                elif corruption=='length':path.write_bytes(b'bad')
                elif corruption=='fifo':path.unlink();os.mkfifo(path)
                else:
                    manifest=json.loads((root/'fixture.json').read_text());manifest['payloads'][0]['relative_path']='../outside'
                    runner.write_json(root/'fixture.json',manifest)
                with patch.object(runner,'LinuxCacheProbe',return_value=FakeCacheProbe()),patch.object(runner.os,'fsync') as sync:
                    with self.assertRaises((OSError,ValueError)):runner.prepare_cold_cache(directory,proof)
                sync.assert_not_called()
                self.assertEqual(json.loads((directory/'cache-preparation.json').read_text())['status'],'failed')

    def test_cold_failure_prevents_run_but_warm_skips_preparation(self):
        for mode in ('cold','warm'):
            with self.subTest(mode=mode),tempfile.TemporaryDirectory() as temporary:
                directory=Path(temporary).resolve();steps=[]
                def child(command,path,timeout):
                    stage=command[1];steps.append(stage);path.mkdir()
                    (path/'stdout.jsonl').write_text(json.dumps(fixture(stage,directory/'fixture'))+'\n')
                    (path/'stderr.log').write_text('')
                    return dict(exit_code=0,timed_out=False,interrupted=False,process_seconds=.01,cpu_user_seconds=.001,cpu_system_seconds=.002,peak_rss_bytes=1000)
                with patch.object(runner,'run_child',side_effect=child),patch.object(runner,'prepare_cold_cache',side_effect=ValueError('not cold')) as prepare:
                    if mode=='cold':
                        with self.assertRaisesRegex(ValueError,'not cold'):runner.measure(Path('/bin/fixture'),directory,CASE,'off',5,cache_mode=mode)
                        self.assertEqual(steps,['prepare'])
                    else:
                        row=runner.measure(Path('/bin/fixture'),directory,CASE,'off',5)
                        prepare.assert_not_called();self.assertEqual(steps,['prepare','run','verify'])
                        self.assertEqual(row['cache_mode'],'warm');self.assertIsNone(row['cache_preparation_sha256'])

    def test_mincore_mapping_never_faults_and_unmaps_on_failure(self):
        from unittest.mock import Mock
        probe=runner.LinuxCacheProbe.__new__(runner.LinuxCacheProbe);probe.page_size=4096;probe.libc=Mock()
        probe.libc.mmap.return_value=4096;probe.libc.munmap.return_value=0
        def minimum(address,length,vector):vector[0]=3;vector[1]=2;return 0
        probe.libc.mincore.side_effect=minimum
        self.assertEqual(probe.snapshot(7,5000)['resident_pages'],1)
        probe.libc.mmap.assert_called_with(None,5000,0,1,7,0)
        probe.libc.munmap.assert_called_with(4096,5000)
        probe.libc.mincore.side_effect=lambda *args:-1
        with self.assertRaises(OSError):probe.snapshot(7,5000)
        self.assertEqual(probe.libc.munmap.call_count,2)
        probe.libc.mmap.return_value=runner.ctypes.c_void_p(-1).value
        with self.assertRaises(OSError):probe.snapshot(7,5000)
        self.assertEqual(probe.libc.munmap.call_count,2)


if __name__ == '__main__':
    unittest.main()
