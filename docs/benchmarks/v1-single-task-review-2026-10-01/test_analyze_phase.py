import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest

ANALYZER = Path(os.environ.get('PHASE_ANALYZER', Path(__file__).with_name('analyze_phase.py')))
RUNNER = Path(os.environ.get('PHASE_RUNNER', '/home/user/rbittorrent/tools/download-baseline/run.py'))


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


phase = load('phase_analyzer', ANALYZER)
runner = load('phase_validator', RUNNER)


def log(repeats=1):
    rows = []
    for _ in range(repeats):
        for event, names in runner.CHECKPOINT_FIELDS.items():
            fields = dict.fromkeys(names, 5)
            for key in ('requests', 'groups'):
                if key in fields:
                    fields[key] = 1
            for key in ('state_writes', 'state_write_attempts'):
                if key in fields:
                    fields[key] = 2
            suffix = ' lock_scope="resource"' if event == 'batch' else ''
            rows.append('DEBUG rbittorrent::checkpoint_timing: checkpoint ' + event
                        + ' timing schema=2 backend="v1" task_id="a" completed=true success=true'
                        + suffix + ' ' + ' '.join(f'{key}={value}' for key, value in fields.items()))
    rows.append('peer session summary failed=false accepted_bytes=1048576 committed_bytes=1048576 '
                'payload_wait_us=1 payload_io_us=2 checkpoint_wait_us=3')
    return '\n'.join(rows)


class PhaseAnalysisTests(unittest.TestCase):
    def test_quantiles_use_events_and_partial_blocks_keep_actual_denominator(self):
        result = phase.summarize([101, 1, 100, 2])
        self.assertEqual(result['p50_us'], 51)
        self.assertEqual(result['p95_us'], 100)
        self.assertEqual(result['sum_us'], 204)
        self.assertEqual(phase.summarize(list(range(1, 18)))['initial_16_event_block_means_us'], [8.5, 17])
        with self.assertRaises(ValueError):
            phase.summarize([])

    def test_valid_populations_preserve_two_write_group(self):
        populations = phase.parse_events(log().encode(), 'synthetic', runner)
        self.assertEqual(set(populations), {'caller', 'batch', 'storage'})
        storage = populations['storage'][0]
        self.assertEqual(storage['state_writes'], 2)
        self.assertEqual(storage['atomic_sync_us'], 5)
        self.assertEqual(phase.population_summary([storage], runner.CHECKPOINT_FIELDS['storage'])
                         ['phases']['atomic_sync_us']['p50_us'], 5)

    def test_schema_one_resolution_is_missing_not_zero(self):
        old = log().replace('schema=2', 'schema=1').replace('lock_scope="resource" ', '')
        old = old.replace('write_lock_wait_us=5', 'global_lock_wait_us=5').replace('lock_resolve_us=5 ', '')
        populations = phase.parse_events(old.encode(), 'synthetic', runner)
        summary = phase.population_summary(populations['batch'], runner.CHECKPOINT_FIELDS['batch'])
        self.assertIsNone(summary['phases']['lock_resolve_us'])
        self.assertEqual(populations['batch'][0]['lock_scope'], 'global')

    def test_event_parser_rejects_invalid_identity_outcome_numbers_and_duplicates(self):
        invalid = [log().replace('backend="v1"', 'backend="v2"'),
                   log().replace('schema=2', 'schema=7'),
                   log().replace('lock_scope="resource"', 'lock_scope="unknown"'),
                   log().replace('success=true', 'success=false'),
                   log().replace('completed=true', 'completed=false'),
                   log().replace('atomic_sync_us=5', 'atomic_sync_us=5 atomic_sync_us=5'),
                   log().replace('atomic_sync_us=5', 'atomic_sync_us=-1'),
                   log().replace('atomic_sync_us=5', 'atomic_sync_us=5.5'),
                   log().replace('atomic_sync_us=5', ''),
                   log().replace('checkpoint batch timing', 'checkpoint unknown timing')]
        for raw in invalid:
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                phase.parse_events(raw.encode(), 'synthetic', runner)

    def make_sample(self, root, text):
        artifact = root / 'sample'
        artifact.mkdir(exist_ok=True)
        fixture = {'schema_version': 2, 'kind': 'v1', 'storage_layout': 'shared',
                   'checkpoint_timing': 'on', 'tasks': 1, 'mib_per_task': 1, 'piece_kib': 256,
                   'total_verified_bytes': 1048576, 'download_seconds': 1, 'shutdown_ms': 0,
                   'task_results': [{'task': 0, 'task_id': 'a', 'verified': True,
                                     'checkpoint_complete': True, 'verified_bytes': 1048576}]}
        (artifact / 'stdout.jsonl').write_text(json.dumps(fixture) + '\n')
        (artifact / 'stderr.log').write_text(text)
        return {**fixture, 'verified_mib_per_second': 1, 'artifact_directory': 'sample',
                'variant': 'after', 'iteration': 0, 'warmup': False, 'pair_index': 1,
                'order': ['before', 'after'],
                **runner.checkpoint_metrics(text, 'v1', {'a'}), **runner.session_metrics(text)}

    def test_full_analysis_matches_metrics_and_keeps_input_hashes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            row = self.make_sample(root, log())
            result = phase.analyze(root, row, runner)
            self.assertEqual(result['backend'], 'v1')
            self.assertEqual(result['schema'], 2)
            self.assertEqual(result['lock_scope'], 'resource')
            self.assertEqual(len(result['stderr_sha256']), 64)
            self.assertEqual(len(result['stdout_sha256']), 64)
            self.assertEqual(result['populations']['storage']['phases']['atomic_sync_us']['p95_us'], 5)
            row['checkpoint_storage_atomic_sync_us'] += 1
            with self.assertRaisesRegex(ValueError, 'differs from results'):
                phase.analyze(root, row, runner)

    def test_full_analysis_rejects_mixed_scope_backend_and_missing_events(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            row = self.make_sample(root, log())
            invalid = [log() + '\n' + log().replace('lock_scope="resource"', 'lock_scope="global"'),
                       log().replace('backend="v1"', 'backend="v2"'),
                       '\n'.join(log().splitlines()[1:]),
                       log().replace('schema=2', 'schema=1', 1)]
            for raw in invalid:
                with self.subTest(raw=raw), self.assertRaises(ValueError):
                    (root / 'sample/stderr.log').write_text(raw)
                    phase.analyze(root, row, runner)

    def test_compensating_write_counts_cannot_hide_invalid_storage_events(self):
        text = log(2)
        text = text.replace('state_write_attempts=2 state_writes=2', 'state_write_attempts=1 state_writes=1', 1)
        # The next event compensates the total, so the original global count
        # conservation passes; individual storage event validation must reject it.
        text = text.replace('state_write_attempts=2 state_writes=2', 'state_write_attempts=3 state_writes=3', 1)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            row = self.make_sample(root, text)
            self.assertEqual(row['checkpoint_storage_state_writes'], 4)
            with self.assertRaisesRegex(ValueError, 'needs two state writes'):
                phase.analyze(root, row, runner)


if __name__ == '__main__':
    unittest.main()
