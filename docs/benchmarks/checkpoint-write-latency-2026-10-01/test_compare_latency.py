import copy
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import shutil
from unittest.mock import patch
import unittest

HERE = Path(__file__).resolve().parent
ROOT = Path(os.environ.get('LATENCY_REPO', HERE.parents[2]))
PHASE_PATH = ROOT / 'docs/benchmarks/v1-single-task-review-2026-10-01/analyze_phase.py'
RUNNER_PATH = ROOT / 'tools/download-baseline/run.py'


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


latency = load('latency', HERE / 'compare_latency.py')
phase = load('phase', PHASE_PATH)
runner = load('runner', RUNNER_PATH)


def log(repeats=1, schema=2, ordered=True, sync=5):
    rows = []
    for _ in range(repeats):
        for event in (('storage', 'batch', 'caller') if ordered else ('caller', 'batch', 'storage')):
            fields = dict.fromkeys(runner.CHECKPOINT_FIELDS[event], 5)
            for key in ('requests', 'groups'):
                if key in fields:
                    fields[key] = 1
            for key in ('state_writes', 'state_write_attempts'):
                if key in fields:
                    fields[key] = 2
            if event == 'storage':
                fields['atomic_sync_us'] = sync
            if event == 'batch' and schema == 1:
                fields['global_lock_wait_us'] = fields.pop('write_lock_wait_us')
                fields.pop('lock_resolve_us')
            scope = ' lock_scope="resource"' if schema == 2 and event == 'batch' else ''
            rows.append('DEBUG rbittorrent::checkpoint_timing: checkpoint ' + event
                        + f' timing schema={schema} backend="v1" task_id="a" completed=true success=true'
                        + scope + ' ' + ' '.join(f'{key}={value}' for key, value in fields.items()))
    rows.append('peer session summary failed=false accepted_bytes=1048576 committed_bytes=1048576 '
                'payload_wait_us=1 payload_io_us=2 checkpoint_wait_us=3')
    return '\n'.join(rows)


def make_group(root, schema=2, ordered=True):
    case = dict(kind='v1', storage_layout='shared', tasks=1, mib_per_task=1,
                piece_kib=256, checkpoint_timing='on')
    item = dict(pair_index=0, iteration=0, warmup=False, case=case, order=['before', 'after'])
    metadata = dict(schedule=[item], checkpoint_timing='on', warmups_per_case_per_variant=0,
                    formal_pairs_per_case=1, provenance={'before': {}, 'after': {}})
    rows = []
    for variant, seconds, sync in [('before', 1, 5), ('after', 2, 10)]:
        text = log(17, schema=schema, ordered=ordered, sync=sync)
        artifact = root / variant
        artifact.mkdir()
        fixture = dict(case, schema_version=2, total_verified_bytes=1048576,
                       download_seconds=seconds, shutdown_ms=0,
                       task_results=[dict(task=0, task_id='a', verified=True,
                                          checkpoint_complete=True, verified_bytes=1048576)])
        (artifact / 'stdout.jsonl').write_text(json.dumps(fixture) + '\n')
        (artifact / 'stderr.log').write_text(text)
        rows.append(dict(fixture, verified_mib_per_second=1 / seconds,
                         artifact_directory=variant, variant=variant, iteration=0,
                         warmup=False, pair_index=0, order=item['order'], status='success',
                         cpu_user_seconds=1, cpu_system_seconds=0.1, cpu_average_cores=0.5,
                         peak_rss_bytes=1000, process_seconds=seconds + 0.1,
                         **runner.checkpoint_metrics(text, 'v1', {'a'}), **runner.session_metrics(text)))
    pairs = [dict(item, before_artifact='before', after_artifact='after',
                  before_mib_per_second=1, after_mib_per_second=0.5,
                  throughput_after_over_before=0.5, throughput_change_percent=-50,
                  download_seconds_after_over_before=2)]
    (root / 'metadata.json').write_text(json.dumps(metadata))
    (root / 'results.jsonl').write_text(''.join(json.dumps(r) + '\n' for r in rows))
    (root / 'pairs.jsonl').write_text(''.join(json.dumps(r) + '\n' for r in pairs))
    return metadata, rows, pairs


class LatencyTests(unittest.TestCase):
    def test_real_validator_analysis_windows_deltas_and_hashes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_group(root)
            result = latency.analyze_root(root, PHASE_PATH, RUNNER_PATH)
            self.assertEqual(result['formal_pairs'], 1)
            pair = result['pairs'][0]
            self.assertTrue(pair['slow_pair'])
            self.assertEqual(pair['phase_sum_delta_us']['storage']['atomic_sync_us'], 85)
            self.assertEqual(pair['download_delta_us'], 1000000)
            self.assertEqual(pair['session_arithmetic_residual_delta_us'], 1000000)
            sample = pair['samples']['after']
            self.assertTrue(sample['association']['proven'])
            self.assertEqual(len(sample['association']['groups']), 17)
            blocks = sample['event_windows']['16']['storage']
            self.assertEqual([b['events'] for b in blocks], [16, 1])
            self.assertEqual(blocks[-1]['phases']['atomic_sync_us']['mean_us'], 10)
            self.assertEqual(blocks[-1]['start_event_ordinal'], 17)
            self.assertEqual(len(sample['event_windows']['32']['storage']), 1)
            self.assertEqual(len(result['input_sha256'][str((root / 'before/stderr.log').resolve())]), 64)

    def test_schema_one_unknown_resolution_propagates_to_delta_and_windows(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_group(root, schema=1)
            pair = latency.analyze_root(root, PHASE_PATH, RUNNER_PATH)['pairs'][0]
            self.assertIsNone(pair['phase_sum_delta_us']['batch']['lock_resolve_us'])
            self.assertIsNone(pair['samples']['before']['event_windows']['16']['batch'][0]
                              ['phases']['lock_resolve_us'])

    def test_unproven_adjacency_reports_only_separate_populations(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_group(root, ordered=False)
            pair = latency.analyze_root(root, PHASE_PATH, RUNNER_PATH)['pairs'][0]
            result = pair['samples']['before']['association']
            self.assertFalse(result['proven'])
            self.assertNotIn('groups', result)
            self.assertIn('caller', pair['samples']['before']['event_windows']['16'])

    def test_association_rejects_multi_request_even_with_adjacent_events(self):
        populations = phase.parse_events(log().encode(), 'synthetic', runner)
        populations['batch'][0]['requests'] = 2
        self.assertFalse(latency.association(populations)['proven'])

    def test_schedule_rejects_missing_duplicate_or_mismatched_rows(self):
        with tempfile.TemporaryDirectory() as tmp:
            metadata, rows, pairs = make_group(Path(tmp))
            variants = []
            variants.append((metadata, rows[:1], pairs))
            variants.append((metadata, rows + [rows[0]], pairs))
            variants.append((metadata, rows, []))
            variants.append((metadata, rows, pairs + pairs))
            for field, value in [('tasks', 4), ('checkpoint_timing', 'off'), ('kind', 'hybrid'),
                                 ('status', 'failed'), ('artifact_directory', 'before')]:
                changed = copy.deepcopy(rows)
                changed[1][field] = value
                variants.append((metadata, changed, pairs))
            changed_meta = copy.deepcopy(metadata)
            changed_meta['formal_pairs_per_case'] = 2
            variants.append((changed_meta, rows, pairs))
            changed_pairs = copy.deepcopy(pairs)
            changed_pairs[0]['throughput_change_percent'] = 10
            variants.append((metadata, rows, changed_pairs))
            for data in variants:
                with self.subTest(data=data), self.assertRaises(ValueError):
                    latency.validate_group(*data)

    def test_individual_two_write_conservation_cannot_be_compensated(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _, rows, _ = make_group(root)
            raw = (root / 'after/stderr.log').read_text()
            raw = raw.replace('state_write_attempts=2 state_writes=2',
                              'state_write_attempts=1 state_writes=1', 1)
            raw = raw.replace('state_write_attempts=2 state_writes=2',
                              'state_write_attempts=3 state_writes=3', 1)
            (root / 'after/stderr.log').write_text(raw)
            # Aggregates stay equal: a real per-event check must catch this.
            self.assertEqual(runner.checkpoint_metrics(raw, 'v1', {'a'})['checkpoint_storage_state_writes'],
                             rows[1]['checkpoint_storage_state_writes'])
            with self.assertRaisesRegex(ValueError, 'needs two state writes'):
                latency.analyze_root(root, PHASE_PATH, RUNNER_PATH)

    def test_truncated_raw_and_changed_recorded_metric_are_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _, rows, _ = make_group(root)
            path = root / 'after/stderr.log'
            original = path.read_text()
            path.write_text('\n'.join(original.splitlines()[1:]))
            with self.assertRaises(ValueError):
                latency.analyze_root(root, PHASE_PATH, RUNNER_PATH)
            path.write_text(original)
            rows[1]['checkpoint_storage_atomic_sync_us'] += 1
            (root / 'results.jsonl').write_text(''.join(json.dumps(r) + '\n' for r in rows))
            with self.assertRaisesRegex(ValueError, 'differs from results'):
                latency.analyze_root(root, PHASE_PATH, RUNNER_PATH)

    def test_all_formal_pairs_retained_including_non_slow(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            metadata, rows, pairs = make_group(root)
            item = dict(metadata['schedule'][0], pair_index=1, iteration=1)
            metadata['schedule'].append(item)
            metadata['formal_pairs_per_case'] = 2
            new_rows = []
            for source, variant in [(rows[1], 'before'), (rows[0], 'after')]:
                artifact = variant + '2'
                shutil.copytree(root / source['artifact_directory'], root / artifact)
                new_rows.append(dict(source, variant=variant, artifact_directory=artifact,
                                     pair_index=1, iteration=1))
            rows += new_rows
            pairs.append(dict(item, before_artifact='before2', after_artifact='after2',
                              before_mib_per_second=0.5, after_mib_per_second=1,
                              throughput_after_over_before=2, throughput_change_percent=100,
                              download_seconds_after_over_before=0.5))
            (root / 'metadata.json').write_text(json.dumps(metadata))
            (root / 'results.jsonl').write_text(''.join(json.dumps(r) + '\n' for r in rows))
            (root / 'pairs.jsonl').write_text(''.join(json.dumps(r) + '\n' for r in pairs))
            result = latency.analyze_root(root, PHASE_PATH, RUNNER_PATH)
            self.assertEqual([pair['slow_pair'] for pair in result['pairs']], [True, False])
            self.assertEqual([pair['pair_index'] for pair in result['pairs']], [0, 1])

    def test_cli_refuses_overwrite_before_reading_inputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / 'evidence.json'
            output.write_text('preserve me')
            with patch('sys.argv', ['compare_latency.py', '/does/not/exist', '--output', str(output)]):
                with self.assertRaisesRegex(ValueError, 'refusing to overwrite'):
                    latency.main()
            self.assertEqual(output.read_text(), 'preserve me')

    def test_duplicate_json_keys_and_nonfinite_values_rejected(self):
        for raw in ('{"x":1,"x":2}', '{"x":NaN}', '{"x":Infinity}'):
            with self.assertRaises(ValueError):
                latency.decode(raw)


if __name__ == '__main__':
    unittest.main()
