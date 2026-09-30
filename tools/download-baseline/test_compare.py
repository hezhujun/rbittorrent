"""Deterministic orchestration tests; no performance runs or Rust builds."""
import contextlib
import importlib.util
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

_spec = importlib.util.spec_from_file_location('baseline_compare', Path(__file__).with_name('compare.py'))
comparison = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(comparison)
REAL_MEASURE = comparison.measure


class ComparisonTests(unittest.TestCase):
    def args(self, root, extra=()):
        return comparison.parse_args([
            '--before-binary', str(root / 'before-bin'), '--before-source-root', str(root / 'before'),
            '--after-binary', str(root / 'after-bin'), '--after-source-root', str(root / 'after'),
            '--output', str(root / 'results'), '--warmups', '0', '--repetitions', '2',
            '--storage-layouts', 'isolated', *extra])

    def test_schedule_balances_every_case_despite_rotation(self):
        for count in (1, 2, 3, 4, 12):
            cases = [{'case': i} for i in range(count)]
            plans = list(comparison.schedule(cases, 1, 4))
            self.assertEqual(len(plans), 5 * count)
            for case in cases:
                formal = [p for p in plans if p['case'] == case and not p['warmup']]
                self.assertEqual([p['order'] for p in formal],
                                 [['before', 'after'], ['after', 'before']] * 2)
            self.assertEqual([p['pair_index'] for p in plans], list(range(len(plans))))
            self.assertEqual([p['case'] for p in plans if p['iteration'] == 1], cases[1:] + cases[:1])
        with self.assertRaises(ValueError):
            list(comparison.schedule([{}], 0, 3))

    def test_cli_rejects_unbalanced_and_invalid_design(self):
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stderr(io.StringIO()):
            for extra in (['--repetitions', '3'], ['--repetitions', '0'], ['--timeout', 'nan'],
                          ['--mib', '0'], ['--warmups', '-1'], ['--tasks', '1,1'],
                          ['--kinds', 'v2,v2'], ['--storage-layouts', 'unknown'],
                          ['--tasks', '2'], ['--mib', '4097'], ['--piece-kib', '15'],
                          ['--piece-kib', '48'], ['--piece-kib', '32768']):
                with self.subTest(extra=extra), self.assertRaises(SystemExit):
                    self.args(Path(tmp), extra)

    def test_pair_ratios_are_adjacent_and_distinct_from_ratio_of_medians(self):
        pairs = []
        for i, (before, after) in enumerate([(1, 4), (10, 20)]):
            plan = {'case': {'kind': 'v2'}, 'iteration': i, 'warmup': False,
                    'order': ['before', 'after'] if i == 0 else ['after', 'before']}
            rows = [{'kind': 'v2', 'variant': v, 'iteration': i, 'warmup': False,
                     'status': 'success', 'artifact_directory': v, 'verified_mib_per_second': value,
                     'download_seconds': 100 / value} for v, value in [('before', before), ('after', after)]]
            pairs.append(comparison.pair_result(plan, rows))
            rows[1]['iteration'] += 1
            with self.assertRaises(ValueError):
                comparison.pair_result(plan, rows)
        result = comparison.pair_summary([*pairs, {**pairs[0], 'warmup': True}])[0]
        self.assertEqual(result['pairs'], 2)
        self.assertEqual(result['paired_ratio_median'], 3)
        self.assertAlmostEqual(result['ratio_of_throughput_medians'], 12 / 5.5)
        self.assertEqual(result['before_first_pairs'], result['after_first_pairs'])
        self.assertEqual(pairs[0]['download_seconds_after_over_before'], 0.25)

    def test_source_fingerprints_use_explicit_roots_not_current_runner_root(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp).resolve()
            def git(command, cwd=None, **kwargs):
                return str(cwd) + '\n' if command[-1] == '--show-toplevel' else cwd.name + '-head\n'
            with patch.object(comparison.subprocess, 'check_output', side_effect=git), \
                 patch.object(comparison.runner, 'production_source_diff', side_effect=lambda root: root.name.encode()):
                fingerprints = []
                for variant in ('before', 'after'):
                    root = base / variant
                    (root / 'examples/download_baseline').mkdir(parents=True)
                    (root / 'tools/download-baseline').mkdir(parents=True)
                    (root / 'examples/download_baseline.rs').write_text(variant)
                    (root / 'tools/download-baseline/run.py').write_text(variant + '-runner')
                    binary = base / (variant + '-bin'); binary.write_text(variant + '-binary')
                    fp, diff = comparison.source_fingerprint(root, binary)
                    self.assertEqual(fp['git_head'], variant + '-head')
                    self.assertEqual(diff, variant.encode())
                    fingerprints.append(fp)
                for key in ('git_head', 'harness_sha256', 'source_runner_sha256', 'binary_sha256'):
                    self.assertNotEqual(fingerprints[0][key], fingerprints[1][key])

    def fake_measure(self, binary, directory, case, timeout):
        tasks = case['tasks']; size = case['mib_per_task'] * 1048576
        # Exercise the real fixture/session parsers using deterministic output.
        fixture = {'schema_version': 2, **case, 'total_verified_bytes': tasks * size,
                   'download_seconds': 2.0 if binary.name == 'before-bin' else 1.0, 'shutdown_ms': 1.0,
                   'task_results': [{'task': i, 'task_id': str(i), 'verified': True,
                                     'checkpoint_complete': True, 'verified_bytes': size} for i in range(tasks)]}
        def child(command, output, timeout, enabled):
            (output / 'stdout.jsonl').write_text(json.dumps(fixture) + '\n')
            (output / 'stderr.log').write_text(f'peer session summary failed=false accepted_bytes={tasks * size} committed_bytes={tasks * size} payload_wait_us=0 payload_io_us=1 checkpoint_wait_us=2\n')
            return {'process_seconds': 3, 'cpu_user_seconds': 1, 'cpu_system_seconds': 1,
                    'cpu_average_cores': 2/3, 'peak_rss_bytes': 1024}
        with patch.object(comparison.runner, 'run_child', side_effect=child):
            return REAL_MEASURE(binary, directory, case, timeout)

    def test_complete_orchestration_reuses_validation_and_excludes_warmup(self):
        with tempfile.TemporaryDirectory() as tmp:
            args = self.args(Path(tmp), ['--warmups', '1'])
            self.run_fake(args)
            metadata = json.loads((args.output / 'metadata.json').read_text())
            summary = json.loads((args.output / 'summary.json').read_text())
            rows = [json.loads(line) for line in (args.output / 'results.jsonl').read_text().splitlines()]
            self.assertEqual((summary['samples'], summary['warmup_samples']), (6, 2))
            self.assertEqual(summary['paired_cases'][0]['pairs'], 2)
            self.assertEqual(summary['paired_cases'][0]['paired_ratio_median'], 2)
            self.assertTrue(all(r['checkpoint_event_schema'] is None for r in rows))
            self.assertEqual(metadata['provenance']['before']['git_head'], 'before')
            self.assertEqual(metadata['provenance']['after']['git_head'], 'after')
            self.assertIn('executed_runner_sha256', metadata)

    def run_fake(self, args, measure=None, fingerprint=None):
        def default_fingerprint(root, binary):
            return {'source_root': str(root), 'binary': str(binary), 'git_head': root.name, 'harness_sha256': 'same'}, b'diff'
        real_check_output = comparison.subprocess.check_output
        def toolchain(command, *positional, **kwargs):
            if command == ['rustc', '--version']:
                return 'test rustc\n'
            return real_check_output(command, *positional, **kwargs)
        with patch.object(comparison, 'source_fingerprint', side_effect=fingerprint or default_fingerprint), \
             patch.object(comparison, 'measure', side_effect=measure or self.fake_measure), \
             patch.object(comparison.subprocess, 'check_output', side_effect=toolchain), \
             contextlib.redirect_stdout(io.StringIO()):
            comparison.compare(args)

    def test_failed_second_variant_and_interrupt_preserve_first_sample(self):
        for error in (ValueError('bad verification'), TimeoutError('fixture timeout'), KeyboardInterrupt()):
            with self.subTest(error=type(error).__name__), tempfile.TemporaryDirectory() as tmp:
                args = self.args(Path(tmp))
                def measure(binary, directory, case, timeout):
                    if binary.name == 'after-bin':
                        (directory / 'stderr.log').write_text('retained failed output')
                        raise error
                    return self.fake_measure(binary, directory, case, timeout)
                with self.assertRaises(type(error)):
                    self.run_fake(args, measure)
                rows = [json.loads(line) for line in (args.output / 'results.jsonl').read_text().splitlines()]
                self.assertEqual([r['status'] for r in rows], ['success', 'failed'])
                failure = json.loads((args.output / 'failure.json').read_text())
                self.assertEqual(failure['sample']['variant'], 'after')
                self.assertEqual(failure['successful_samples'], 1)
                self.assertFalse((args.output / 'summary.json').exists())
                self.assertFalse((args.output / 'pairs.jsonl').exists())
                self.assertEqual((args.output / rows[1]['artifact_directory'] / 'stderr.log').read_text(), 'retained failed output')

    def test_source_drift_after_execution_rejects_sample(self):
        with tempfile.TemporaryDirectory() as tmp:
            args = self.args(Path(tmp)); calls = 0
            def fingerprint(root, binary):
                nonlocal calls
                calls += 1
                return {'source_root': str(root), 'binary': str(binary),
                        'git_head': 'changed' if calls >= 4 else root.name, 'harness_sha256': 'same'}, b'diff'
            with self.assertRaisesRegex(ValueError, 'changed during comparison'):
                self.run_fake(args, fingerprint=fingerprint)
            rows = [json.loads(line) for line in (args.output / 'results.jsonl').read_text().splitlines()]
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]['status'], 'failed')
            self.assertTrue(list(args.output.glob('*/stdout.jsonl')))

    def test_different_fixture_sources_fail_before_any_sample(self):
        with tempfile.TemporaryDirectory() as tmp:
            args = self.args(Path(tmp))
            def fingerprint(root, binary):
                return {'source_root': str(root), 'binary': str(binary),
                        'git_head': root.name, 'harness_sha256': root.name}, b'diff'
            with self.assertRaisesRegex(ValueError, 'harness sources differ'):
                self.run_fake(args, fingerprint=fingerprint)
            failure = json.loads((args.output / 'failure.json').read_text())
            self.assertEqual(failure['successful_samples'], 0)
            self.assertEqual(failure['provenance']['before']['harness_sha256'], 'before')
            self.assertFalse((args.output / 'results.jsonl').exists())
            self.assertFalse((args.output / 'summary.json').exists())

    def test_measure_rejects_failed_sessions_and_incorrect_verified_counts(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            case = {'kind': 'v2', 'tasks': 1, 'mib_per_task': 1, 'piece_kib': 256,
                    'storage_layout': 'isolated', 'checkpoint_timing': 'off'}
            self.fake_measure(Path('before-bin'), directory, case, 1)
            for log in ('peer session summary failed=true accepted_bytes=1048576 committed_bytes=1048576 payload_wait_us=0 payload_io_us=0 checkpoint_wait_us=0',
                        'peer session summary failed=false accepted_bytes=1048576 committed_bytes=1 payload_wait_us=0 payload_io_us=0 checkpoint_wait_us=0'):
                (directory / 'stderr.log').write_text(log)
                with patch.object(comparison.runner, 'run_child', return_value={}), self.assertRaises(ValueError):
                    comparison.measure(Path('before-bin'), directory, case, 1)


if __name__ == '__main__':
    unittest.main()
