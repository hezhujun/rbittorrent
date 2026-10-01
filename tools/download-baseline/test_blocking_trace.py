import copy
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location('blocking_trace', Path(__file__).with_name('blocking_trace.py'))
trace = importlib.util.module_from_spec(spec)
spec.loader.exec_module(trace)


def fixture(kind='v1', pieces=1, tasks=1):
    return {'kind': kind, 'piece_kib': 256, 'tasks': tasks,
            'task_results': [{'task_id': f'task{i}', 'verified_bytes': pieces * 256 * 1024,
                              'verified': True, 'checkpoint_complete': True} for i in range(tasks)]}


def capture(kind='v1', pieces=1, tasks=1):
    phases = []
    roles = ['resume'] if kind == 'v2' else ['manifest', 'sidecar']
    write_id = 0
    for task in range(tasks):
        for _ in range(pieces):
            for role in roles:
                for operation in ['sync_data', 'rename']:
                    phase_id = len(phases)
                    start = phase_id * 1000
                    child = {
                        'span_id': phase_id, 'tokio_task_id': phase_id + 100,
                        'function': ('tokio::fs::file::File::sync_data::{{closure}}::{{closure}}'
                                     if operation == 'sync_data' else 'tokio::fs::rename::rename::{{closure}}::{{closure}}'),
                        'created_ns': start + 10, 'first_enter_ns': start + 30,
                        'first_exit_ns': start + 60, 'last_enter_ns': start + 61,
                        'last_exit_ns': start + 65, 'enter_count': 2, 'exit_count': 2,
                        'closed': True, 'classification': 'completed_closure',
                        'derived': {'pre_spawn_ns': 10, 'spawn_to_poll_ns': 20,
                                    'closure_poll_ns': 30, 'closure_end_to_await_ns': 40}}
                    phases.append({'phase_id': phase_id, 'write_id': write_id,
                                   'backend': 'v2' if kind == 'v2' else 'v1', 'task_id': f'task{task}',
                                   'role': role, 'phase': operation,
                                   'start_ns': start, 'await_completed_ns': start + 100,
                                   'completed': True, 'success': True, 'closed': True,
                                   'blocking_children': [child]})
                write_id += 1
    return {'schema_version': 1, 'capture': 'tokio-blocking-checkpoint',
            'clock': 'Instant relative nanoseconds', 'feature': 'checkpoint-blocking-diagnostics',
            'complete': True, 'run_success': True, 'capacity': 10000, 'overflow_events': 0,
            'issues': [], 'phases': phases}


class BlockingTraceTests(unittest.TestCase):
    def test_actual_partition_and_drop_pair_excluded(self):
        summary = trace.validate_trace(capture(), fixture())
        self.assertEqual(summary['validated_phase_count'], 4)
        self.assertEqual(summary['validated_write_count'], 2)
        distribution = summary['by_phase']['sync_data']['distributions']
        self.assertEqual(distribution['closure_poll_ns']['sum_ns'], 60)
        self.assertEqual(distribution['closure_end_to_await_ns']['sum_ns'], 80)
        self.assertEqual(distribution['phase_elapsed_ns']['sum_ns'], 200)
        self.assertEqual(sum(distribution[key]['sum_ns'] for key in trace.DERIVED_FIELDS), 200)

    def test_real_event_quantiles_and_partial_windows(self):
        self.assertEqual(trace.distribution([101, 1, 100, 2]),
                         {'count': 4, 'sum_ns': 204, 'mean_ns': 51, 'p50_ns': 51,
                          'p95_ns': 100, 'p99_ns': 100, 'min_ns': 1, 'max_ns': 101})
        summary = trace.validate_trace(capture(pieces=17), fixture(pieces=17))
        group = summary['by_task_role_phase'][0]
        self.assertEqual([w['events'] for w in group['ordered_windows']['16']], [16, 1])
        self.assertEqual(group['ordered_windows']['16'][-1]['durations']['closure_poll_ns']['mean_ns'], 30)
        self.assertEqual(len(group['ordered_windows']['32']), 1)

    def test_v2_hybrid_and_multiple_task_expected_counts(self):
        for kind, phases, writes in [('v1', 24, 12), ('hybrid', 24, 12), ('v2', 12, 6)]:
            with self.subTest(kind=kind):
                result = trace.validate_trace(capture(kind, pieces=3, tasks=2), fixture(kind, pieces=3, tasks=2))
                self.assertEqual(result['validated_phase_count'], phases)
                self.assertEqual(result['validated_write_count'], writes)
        f = fixture('v2')
        f['task_results'][0]['verified_bytes'] = 1
        self.assertEqual(trace.validate_trace(capture('v2'), f)['expected_pieces_by_task'], {'task0': 1})

    def test_rejects_missing_duplicate_wrong_identity_and_write_link(self):
        variants = []
        data = capture(); data['phases'].pop(); variants.append(data)
        data = capture(); data['phases'].append(copy.deepcopy(data['phases'][0])); variants.append(data)
        for field, value in [('phase_id', 1), ('task_id', 'unknown'), ('backend', 'v2'),
                             ('role', 'resume'), ('phase', 'open'), ('write_id', 1)]:
            data = capture(); data['phases'][0][field] = value; variants.append(data)
        data = capture(); data['phases'][1]['blocking_children'][0]['span_id'] = 0; variants.append(data)
        data = capture(); data['phases'][1]['blocking_children'][0]['tokio_task_id'] = 100; variants.append(data)
        for data in variants:
            with self.subTest(data=data), self.assertRaises(ValueError):
                trace.validate_trace(data, fixture())

    def test_rejects_incomplete_cancelled_empty_overflow_and_issues(self):
        for field, value in [('complete', False), ('run_success', False), ('phases', []),
                             ('capacity', 0), ('capacity', 7), ('overflow_events', 1), ('issues', ['dropped'])]:
            data = capture(); data[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                trace.validate_trace(data, fixture())
        for field in ['completed', 'success', 'closed']:
            data = capture(); data['phases'][0][field] = False
            with self.subTest(field=field), self.assertRaises(ValueError):
                trace.validate_trace(data, fixture())
        for field, value in [('classification', 'incomplete_or_unverified'), ('closed', False),
                             ('enter_count', 1), ('exit_count', 3), ('derived', None)]:
            data = capture(); data['phases'][0]['blocking_children'][0][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                trace.validate_trace(data, fixture())
        data = capture(); data['phases'][0]['blocking_children'] *= 2
        with self.assertRaises(ValueError):trace.validate_trace(data, fixture())

    def test_rejects_timestamp_reversal_and_forged_derived(self):
        for field, value in [('created_ns', 0), ('first_enter_ns', 9), ('first_exit_ns', 29),
                             ('last_enter_ns', 59), ('last_exit_ns', 101)]:
            data = capture(); data['phases'][0]['blocking_children'][0][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                trace.validate_trace(data, fixture())
        for field in trace.DERIVED_FIELDS:
            data = capture(); data['phases'][0]['blocking_children'][0]['derived'][field] += 1
            with self.subTest(field=field), self.assertRaises(ValueError):
                trace.validate_trace(data, fixture())
        # Each phase is individually consistent, but the two operations are reversed.
        data = capture()
        for phase in data['phases'][:2]:
            phase['phase'] = 'rename' if phase['phase'] == 'sync_data' else 'sync_data'
            child = phase['blocking_children'][0]
            child['function'] = ('tokio::fs::rename::rename::{{closure}}' if phase['phase'] == 'rename'
                                 else 'tokio::fs::file::File::sync_data::{{closure}}')
        with self.assertRaisesRegex(ValueError, 'rename begins'):
            trace.validate_trace(data, fixture())

    def test_rejects_bool_null_float_and_oversized_integer(self):
        for value in [True, False, None, 1.0, -1, 2**64]:
            for field in ['phase_id', 'write_id', 'start_ns', 'await_completed_ns']:
                data = capture(); data['phases'][0][field] = value
                with self.subTest(value=value, field=field), self.assertRaises(ValueError):
                    trace.validate_trace(data, fixture())
            data = capture(); data['phases'][0]['blocking_children'][0]['tokio_task_id'] = value
            with self.assertRaises(ValueError):trace.validate_trace(data, fixture())
        data = capture(); data['schema_version'] = True
        with self.assertRaises(ValueError):trace.validate_trace(data, fixture())

    def test_function_match_rejects_unrelated_and_allows_exact_box(self):
        good = 'tokio::fs::file::File::sync_data::{{closure}}::{{closure}}'
        for function in [good, 'alloc::boxed::Box<' + good + '>']:
            data = capture(); data['phases'][0]['blocking_children'][0]['function'] = function
            trace.validate_trace(data, fixture())
        for function in ['tokio::fs::rename::rename<&std::path::PathBuf, &std::path::Path>::{{closure}}::{{closure}}',
                         'alloc::boxed::Box<tokio::fs::rename::rename<std::sync::Arc<std::path::PathBuf>, &std::path::Path>::{{closure}}>']:
            data = capture(); data['phases'][1]['blocking_children'][0]['function'] = function
            trace.validate_trace(data, fixture())
        for function in ['tokio::fs::rename::rename_evil<&Path>::{{closure}}',
                         'tokio::fs::rename::rename<Path::{{closure}}',
                         'tokio::fs::rename::rename<Path>::other::{{closure}}']:
            data = capture(); data['phases'][1]['blocking_children'][0]['function'] = function
            with self.subTest(function=function), self.assertRaises(ValueError):
                trace.validate_trace(data, fixture())
        for function in [good.replace('sync_data', 'sync_data_evil'), 'other::' + good,
                         good + '::other', 'tokio::fs::rename::rename::{{closure}}', 'Box<' + good + '>']:
            data = capture(); data['phases'][0]['blocking_children'][0]['function'] = function
            with self.subTest(function=function), self.assertRaises(ValueError):
                trace.validate_trace(data, fixture())

    def test_load_trace_keeps_raw_hash_and_rejects_duplicate_keys_nan(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'trace.json'
            path.write_text(json.dumps(capture()))
            result = trace.load_trace(path, fixture())
            self.assertEqual(result['raw_sha256'], trace.hashlib.sha256(path.read_bytes()).hexdigest())
            self.assertEqual(len(result['validator_sha256']), 64)
            for raw in ['{"schema_version":1,"schema_version":1}', '{"value":NaN}', '{"value":Infinity}']:
                path.write_text(raw)
                with self.subTest(raw=raw), self.assertRaises(ValueError):
                    trace.load_trace(path, fixture())

    def test_time_values_remain_exact_above_float_integer_precision(self):
        data = capture()
        offset = 2**54
        for phase in data['phases']:
            phase['start_ns'] += offset
            phase['await_completed_ns'] += offset
            child = phase['blocking_children'][0]
            for field in ['created_ns', 'first_enter_ns', 'first_exit_ns', 'last_enter_ns', 'last_exit_ns']:
                child[field] += offset
        result = trace.validate_trace(data, fixture())
        self.assertEqual(result['by_phase']['sync_data']['distributions']['phase_elapsed_ns']['sum_ns'], 200)


if __name__ == '__main__':
    unittest.main()
