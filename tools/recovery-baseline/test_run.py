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
        changes += [{'schema': 2}, {'schema': True}, {'backend': 'v2'}, {'task_id': 'foreign'},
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

    def test_main_preserves_failed_sample_and_finishes_fixed_schedule(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); binary = root / 'binary'; binary.write_bytes(b'fixture')
            output = root / 'results'
            proof = {'source_files': {'examples/recovery_baseline.rs': 'a' * 64}}
            calls = []
            def measure(binary, path, case, timing, timeout):
                calls.append(path)
                if len(calls) == 1:
                    raise ValueError('fixture failure preserved')
                return {'elapsed_ns': 1000, 'process_seconds': 0.001, 'cpu_seconds': 0.001,
                        'peak_rss_bytes': 1024, 'fixture': fixture(root=path / 'fixture'), 'recovery_event': None}
            with patch.object(runner, 'source_fingerprint', return_value=(proof, b'')), patch.object(runner, 'measure', side_effect=measure):
                code = runner.main(['--binary', str(binary), '--source-root', str(root), '--output', str(output),
                                    '--kinds', 'v1', '--layouts', 'single', '--conditions', 'complete',
                                    '--mib', '1', '--warmup-pairs', '0', '--pairs', '2'])
            self.assertEqual(code, 1)
            self.assertEqual(len(set(calls)), 4)
            rows = [json.loads(line) for line in (output / 'results.jsonl').read_text().splitlines()]
            self.assertEqual([row['status'] for row in rows], ['failed', 'success', 'success', 'success'])
            summary = json.loads((output / 'summary.json').read_text())
            self.assertFalse(summary['data_valid'])
            self.assertEqual(summary['observed_samples'], 4)
            self.assertEqual(summary['groups'][0]['paired_samples'], 1)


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


if __name__ == '__main__':
    unittest.main()
