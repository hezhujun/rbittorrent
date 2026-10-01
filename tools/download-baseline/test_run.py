import importlib.util
import json
import os
import subprocess
import time
from pathlib import Path
import sys
import tempfile
import unittest

spec = importlib.util.spec_from_file_location('download_baseline', Path(__file__).with_name('run.py'))
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class Measurements(unittest.TestCase):
    def test_session_totals_ignore_piece_logs_and_preserve_failures(self):
        log = ('payload_wait_us=999 peer piece commit timing\n'
               '\x1b[32mpeer session summary\x1b[0m failed=false accepted_bytes=9 committed_bytes=8 '
               'payload_wait_us=1 payload_io_us=2 checkpoint_wait_us=3\n'
               'peer session summary failed=true accepted_bytes=2 committed_bytes=0 '
               'payload_wait_us=4 payload_io_us=5 checkpoint_wait_us=6\n')
        got = runner.session_metrics(log)
        self.assertEqual(got['sessions'], 2)
        self.assertEqual(got['failed_sessions'], 1)
        self.assertEqual(got['committed_bytes'], 8)
        self.assertEqual(got['payload_wait_us'], 5)
        self.assertEqual(got['checkpoint_wait_us'], 9)
        with self.assertRaises(ValueError):
            runner.session_metrics('peer session summary accepted_bytes=3')
        with self.assertRaises(ValueError):
            runner.session_metrics('no summaries')
        for outcome in ('', 'failed=unknown'):
            with self.assertRaises(ValueError):
                runner.session_metrics('peer session summary ' + outcome + ' accepted_bytes=1 '
                                       'committed_bytes=1 payload_wait_us=0 payload_io_us=0 checkpoint_wait_us=0')

    def test_resource_units(self):
        self.assertEqual(runner.peak_rss_bytes(2048, 'Darwin'), 2048)
        self.assertEqual(runner.peak_rss_bytes(2048, 'Linux'), 2097152)

    def test_aggregation_excludes_warmup_and_keeps_distinct_cases(self):
        fields = ('verified_mib_per_second', 'download_seconds', 'shutdown_ms',
                  'process_seconds', 'cpu_user_seconds', 'cpu_system_seconds',
                  'cpu_average_cores', 'peak_rss_bytes', *runner.METRICS, *runner.CHECKPOINT_METRICS)
        def row(value, warmup=False, tasks=1, layout='isolated', timing='on'):
            return {'kind': 'v1', 'storage_layout': layout, 'checkpoint_timing': timing,
                    'checkpoint_event_schema': 1 if timing == 'on' else None,
                    'checkpoint_lock_scope': 'global' if timing == 'on' else None, 'tasks': tasks, 'piece_kib': 256, 'warmup': warmup,
                    **dict.fromkeys(fields, value)}
        summary = runner.aggregate([row(999, True), row(2), row(8), row(6), row(50, tasks=4)])
        self.assertEqual(summary[0]['samples'], 3)
        self.assertEqual(summary[0]['verified_mib_per_second'], {'median': 6, 'min': 2, 'max': 8})
        self.assertEqual(summary[1]['samples'], 1)
        modes = runner.aggregate([row(2), row(8, layout='shared'), row(4, timing='off')])
        self.assertEqual(len(modes), 3)
        self.assertEqual({(case['storage_layout'], case['checkpoint_timing']) for case in modes},
                         {('isolated', 'on'), ('isolated', 'off'), ('shared', 'on')})

    def test_fixture_validation_rejects_partial_or_wrong_case(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'out.jsonl'
            result = {'schema_version': 2, 'storage_layout': 'isolated', 'checkpoint_timing': 'on',
                      'kind': 'v2', 'tasks': 4, 'mib_per_task': 1, 'piece_kib': 256,
                      'total_verified_bytes': 4 * 1048576, 'download_seconds': 2, 'shutdown_ms': 0}
            result['task_results'] = [{'task': i, 'task_id': f'{i:064x}', 'verified': True, 'checkpoint_complete': True,
                                       'verified_bytes': 1048576} for i in range(4)]
            path.write_text(json.dumps(result) + '\n')
            self.assertEqual(runner.load_fixture(path, 'v2', 4, 1, 256)['verified_mib_per_second'], 2)
            with self.assertRaises(ValueError):
                runner.load_fixture(path, 'v1', 4, 1, 256)
            for invalid in (float('nan'), float('inf'), True):
                result['download_seconds'] = invalid
                path.write_text(json.dumps(result) + '\n')
                with self.assertRaises(ValueError):
                    runner.load_fixture(path, 'v2', 4, 1, 256)
            result['download_seconds'] = 2
            path.write_text(json.dumps(result) + '\n')
            with self.assertRaises(ValueError):
                runner.load_fixture(path, 'v2', 4, 1, 256, 'shared')
            with self.assertRaises(ValueError):
                runner.load_fixture(path, 'v2', 4, 1, 256, checkpoint_timing='off')
            for field in ('schema_version', 'storage_layout', 'checkpoint_timing'):
                old = result.pop(field)
                path.write_text(json.dumps(result) + '\n')
                with self.assertRaises(ValueError):
                    runner.load_fixture(path, 'v2', 4, 1, 256)
                result[field] = old
            result['total_verified_bytes'] -= 1
            path.write_text(json.dumps(result) + '\n')
            with self.assertRaises(ValueError):
                runner.load_fixture(path, 'v2', 4, 1, 256)

    def checkpoint_log(self, task_ids=('a',), backend='v1', schema=1, scope=None):
        lines = []
        for task_id in task_ids:
            for event, fields in runner.CHECKPOINT_FIELDS.items():
                # task_id in the enclosing peer span must not be parsed twice.
                values = dict.fromkeys(fields, 2)
                for count in ('requests', 'groups'):
                    if count in values:
                        values[count] = 1
                for count in ('state_write_attempts', 'state_writes'):
                    if count in values:
                        values[count] = 1 if backend == 'v2' else 2
                if event == 'batch' and schema == 1:
                    values['global_lock_wait_us'] = values.pop('write_lock_wait_us')
                    del values['lock_resolve_us']
                lock_field = (f'lock_scope="{scope or ("resource" if backend == "v2" else "global")}" '
                              if event == 'batch' and schema == 2 else '')
                lines.append(f'DEBUG peer_session{{task_id={task_id}}}: '
                    f'rbittorrent::checkpoint_timing: checkpoint {event} timing '
                    f'schema={schema} backend="{backend}" task_id={task_id} completed=true success=true '
                    + lock_field + ' '.join(f'{field}={value}' for field, value in values.items()))
        return '\n'.join(lines)

    def test_checkpoint_layers_are_independent_and_ignore_other_logs(self):
        log = self.checkpoint_log(('a', 'b'))
        log += ('\npeer session summary checkpoint_wait_us=900'
                '\nDEBUG checkpoint storage timing atomic_sync_us=999')
        metrics = runner.checkpoint_metrics(log, 'hybrid', {'a', 'b'})
        self.assertEqual(metrics['checkpoint_caller_events'], 2)
        self.assertEqual(metrics['checkpoint_storage_atomic_sync_us'], 4)
        self.assertEqual(metrics['checkpoint_storage_atomic_write_us'], 4)
        self.assertEqual(metrics['checkpoint_storage_state_writes'], 4)
        self.assertEqual(metrics['checkpoint_batch_requests'], 2)
        self.assertEqual(runner.checkpoint_metrics(self.checkpoint_log(backend='v2'), 'v2', {'a'})
                         ['checkpoint_storage_events'], 1)

    def test_checkpoint_schema_compatibility_keeps_scope_and_unknown_resolution(self):
        legacy = runner.checkpoint_metrics(self.checkpoint_log(backend='v2'), 'v2', {'a'})
        current = runner.checkpoint_metrics(self.checkpoint_log(backend='v2', schema=2), 'v2', {'a'})
        self.assertEqual(legacy['checkpoint_event_schema'], 1)
        self.assertEqual(legacy['checkpoint_lock_scope'], 'global')
        self.assertEqual(legacy['checkpoint_batch_write_lock_wait_us'], 2)
        self.assertIsNone(legacy['checkpoint_batch_lock_resolve_us'])
        self.assertNotIn('checkpoint_batch_global_lock_wait_us', current)
        self.assertEqual(current['checkpoint_event_schema'], 2)
        self.assertEqual(current['checkpoint_lock_scope'], 'resource')
        self.assertEqual(current['checkpoint_batch_write_lock_wait_us'], 2)
        self.assertEqual(current['checkpoint_batch_lock_resolve_us'], 2)
        global_v1 = runner.checkpoint_metrics(self.checkpoint_log(schema=2), 'v1', {'a'})
        self.assertEqual(global_v1['checkpoint_lock_scope'], 'global')
        fallback = runner.checkpoint_metrics(self.checkpoint_log(backend='v2', schema=2, scope='global'), 'v2', {'a'})
        self.assertEqual(fallback['checkpoint_lock_scope'], 'global')
        fields = ('verified_mib_per_second', 'download_seconds', 'shutdown_ms',
                  'process_seconds', 'cpu_user_seconds', 'cpu_system_seconds',
                  'cpu_average_cores', 'peak_rss_bytes', *runner.METRICS)
        common = {'kind': 'v2', 'storage_layout': 'shared', 'checkpoint_timing': 'on',
                  'tasks': 1, 'piece_kib': 256, 'warmup': False, **dict.fromkeys(fields, 1)}
        groups = runner.aggregate([{**common, **legacy}, {**common, **current}, {**common, **fallback}])
        self.assertEqual(len(groups), 3)
        self.assertIsNone(groups[0]['checkpoint_batch_lock_resolve_us'])

    def test_checkpoint_schema_two_rejects_missing_scope_and_mixed_semantics(self):
        current = self.checkpoint_log(backend='v2', schema=2)
        invalid = [current.replace('lock_scope="resource" ', ''),
                   current.replace('lock_scope="resource"', 'lock_scope="unknown"'),
                   current.replace('lock_resolve_us=2', ''),
                   current.replace('write_lock_wait_us=2', 'global_lock_wait_us=2'),
                   current + '\n' + self.checkpoint_log(backend='v2')]
        for log in invalid:
            with self.subTest(log=log), self.assertRaises(ValueError):
                runner.checkpoint_metrics(log, 'v2', {'a'})

    def test_v1_hybrid_resource_scope_preserves_backend_counts_and_grouping(self):
        resource = self.checkpoint_log(schema=2, scope='resource')
        global_log = self.checkpoint_log(schema=2, scope='global')
        fields = ('verified_mib_per_second', 'download_seconds', 'shutdown_ms',
                  'process_seconds', 'cpu_user_seconds', 'cpu_system_seconds',
                  'cpu_average_cores', 'peak_rss_bytes', *runner.METRICS)
        for kind in ('v1', 'hybrid'):
            with self.subTest(kind=kind):
                actual = runner.checkpoint_metrics(resource, kind, {'a'})
                self.assertEqual(actual['checkpoint_event_schema'], 2)
                self.assertEqual(actual['checkpoint_lock_scope'], 'resource')
                self.assertEqual(actual['checkpoint_batch_lock_resolve_us'], 2)
                self.assertEqual(actual['checkpoint_storage_state_writes'], 2)
                common = {'kind': kind, 'storage_layout': 'shared', 'checkpoint_timing': 'on',
                          'tasks': 1, 'piece_kib': 256, 'warmup': False, **dict.fromkeys(fields, 1)}
                fallback = runner.checkpoint_metrics(global_log, kind, {'a'})
                groups = runner.aggregate([{**common, **actual}, {**common, **fallback}])
                self.assertEqual({row['checkpoint_lock_scope'] for row in groups}, {'resource', 'global'})
                self.assertTrue(all(row['samples'] == 1 for row in groups))
                invalid = [(resource.replace('lock_scope="resource"', 'lock_scope="unknown"'), 'scope'),
                           (resource.replace('backend="v1"', 'backend="v2"'), 'backend'),
                           (resource.replace('state_writes=2', 'state_writes=1'), 'counts do not balance')]
                for log, message in invalid:
                    with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                        runner.checkpoint_metrics(log, kind, {'a'})

    def test_mixed_scopes_keep_independent_totals_and_aggregate_numerically(self):
        for kind in ('v1', 'hybrid', 'v2'):
            backend = 'v2' if kind == 'v2' else 'v1'
            global_log = self.checkpoint_log(schema=2, scope='global', backend=backend)
            resource_log = self.checkpoint_log(schema=2, scope='resource', backend=backend)
            resource_log = resource_log.replace('write_lock_wait_us=2', 'write_lock_wait_us=7')
            resource_log = resource_log.replace('lock_resolve_us=2', 'lock_resolve_us=11')
            with self.subTest(kind=kind):
                metrics = runner.checkpoint_metrics(global_log + '\n' + resource_log, kind, {'a'})
                self.assertEqual(metrics['checkpoint_lock_scope'], 'mixed')
                self.assertEqual(metrics['checkpoint_event_schema'], 2)
                self.assertEqual(metrics['checkpoint_batch_write_lock_wait_us'], 9)
                self.assertEqual(metrics['checkpoint_batch_lock_resolve_us'], 13)
                for scope, wait, resolve in (('global', 2, 2), ('resource', 7, 11)):
                    for name in ('events', 'requests', 'groups'):
                        self.assertEqual(metrics[f'checkpoint_batch_{scope}_{name}'], 1)
                    self.assertEqual(metrics[f'checkpoint_batch_{scope}_write_lock_wait_us'], wait)
                    self.assertEqual(metrics[f'checkpoint_batch_{scope}_lock_resolve_us'], resolve)
                for name in runner.CHECKPOINT_SCOPE_FIELDS:
                    self.assertEqual(sum(metrics[f'checkpoint_batch_{scope}_{name}']
                                         for scope in ('global', 'resource')),
                                     metrics[f'checkpoint_batch_{name}'])
                fields = ('verified_mib_per_second', 'download_seconds', 'shutdown_ms',
                          'process_seconds', 'cpu_user_seconds', 'cpu_system_seconds',
                          'cpu_average_cores', 'peak_rss_bytes', *runner.METRICS)
                common = {'kind': kind, 'storage_layout': 'shared', 'checkpoint_timing': 'on',
                          'tasks': 1, 'piece_kib': 256, 'warmup': False, **dict.fromkeys(fields, 1)}
                single = runner.checkpoint_metrics(global_log, kind, {'a'})
                groups = runner.aggregate([{**common, **metrics}, {**common, **metrics},
                                           {**common, **single}])
                self.assertEqual({row['checkpoint_lock_scope'] for row in groups}, {'mixed', 'global'})
                mixed = next(row for row in groups if row['checkpoint_lock_scope'] == 'mixed')
                self.assertEqual(mixed['samples'], 2)
                self.assertEqual(mixed['checkpoint_batch_resource_write_lock_wait_us'],
                                 {'median': 7, 'min': 7, 'max': 7})
                self.assertTrue(all(type(metrics[field]) is int for field in runner.CHECKPOINT_METRICS))

    def test_scope_breakdown_counts_real_batches_without_multiplying_by_requests(self):
        first = self.checkpoint_log(schema=2, scope='global').splitlines()
        # Two callers share one physical group; the resource batch has one caller.
        first[1] = first[1].replace('requests=1', 'requests=2')
        first[2] = first[2].replace('requests=1', 'requests=2')
        log = '\n'.join([*first, first[0], self.checkpoint_log(schema=2, scope='resource')])
        metrics = runner.checkpoint_metrics(log, 'hybrid', {'a'})
        self.assertEqual(metrics['checkpoint_caller_events'], 3)
        self.assertEqual(metrics['checkpoint_storage_events'], 2)
        self.assertEqual(metrics['checkpoint_batch_global_events'], 1)
        self.assertEqual(metrics['checkpoint_batch_global_requests'], 2)
        self.assertEqual(metrics['checkpoint_batch_global_groups'], 1)
        self.assertEqual(metrics['checkpoint_batch_global_write_lock_wait_us'], 2)
        self.assertEqual(metrics['checkpoint_batch_resource_requests'], 1)
        self.assertEqual(metrics['checkpoint_storage_state_writes'], 4)

    def test_mixed_scopes_still_reject_missing_counts_unknown_scope_and_schema(self):
        global_log = self.checkpoint_log(schema=2, scope='global')
        resource_log = self.checkpoint_log(schema=2, scope='resource')
        valid = global_log + '\n' + resource_log
        missing_batch = '\n'.join(line for index, line in enumerate(valid.splitlines()) if index != 1)
        invalid = [missing_batch,
                   valid.replace('groups=1', 'groups=2', 1),
                   valid.replace('requests=1', 'requests=2', 1),
                   valid.replace('state_writes=2', 'state_writes=1', 1),
                   valid.replace('lock_scope="resource"', 'lock_scope="mixed"'),
                   valid.replace('lock_scope="resource"', 'lock_scope="unknown"'),
                   valid.replace('lock_resolve_us=2', 'lock_resolve_us=true', 1),
                   valid + '\n' + self.checkpoint_log()]
        for log in invalid:
            with self.subTest(log=log), self.assertRaises(ValueError):
                runner.checkpoint_metrics(log, 'v1', {'a'})

    def test_scope_breakdown_preserves_legacy_unknown_and_historical_rows(self):
        legacy = runner.checkpoint_metrics(self.checkpoint_log(), 'v1', {'a'})
        self.assertEqual(legacy['checkpoint_batch_global_events'], 1)
        self.assertEqual(legacy['checkpoint_batch_resource_events'], 0)
        for scope in ('global', 'resource'):
            self.assertIsNone(legacy[f'checkpoint_batch_{scope}_lock_resolve_us'])
        fields = ('verified_mib_per_second', 'download_seconds', 'shutdown_ms',
                  'process_seconds', 'cpu_user_seconds', 'cpu_system_seconds',
                  'cpu_average_cores', 'peak_rss_bytes', *runner.METRICS)
        historical = {key: value for key, value in legacy.items()
                      if key not in runner.CHECKPOINT_SCOPE_METRICS}
        common = {'kind': 'v1', 'storage_layout': 'shared', 'checkpoint_timing': 'on',
                  'tasks': 1, 'piece_kib': 256, 'warmup': False, **dict.fromkeys(fields, 1)}
        summary = runner.aggregate([{**common, **historical}])[0]
        self.assertTrue(all(summary[field] is None for field in runner.CHECKPOINT_SCOPE_METRICS))
        # Different instrumentation availability must not silently drop samples.
        with self.assertRaisesRegex(ValueError, 'missing timing values'):
            runner.aggregate([{**common, **legacy}, {**common, **historical}])

    def test_checkpoint_validation_rejects_missing_failed_or_malformed_events(self):
        valid = self.checkpoint_log()
        invalid = ['', valid.replace('schema=1', 'schema=3'),
                   valid.replace('completed=true', 'completed=false'),
                   valid.replace('success=true', 'success=false'),
                   valid.replace('atomic_sync_us=2', 'atomic_sync_us=-1'),
                   valid.replace('atomic_sync_us=2', 'atomic_sync_us=2.5'),
                   valid.replace('atomic_sync_us=2', 'atomic_sync_us=2 atomic_sync_us=2'),
                   valid.replace('atomic_sync_us=2', ''),
                   valid.replace('backend="v1"', 'backend="v2"'),
                   valid.replace('task_id=a completed', 'task_id=unexpected completed'),
                   '\n'.join(valid.splitlines()[:2])]
        for log in invalid:
            with self.subTest(log=log), self.assertRaises(ValueError):
                runner.checkpoint_metrics(log, 'v1', {'a'})
        with self.assertRaises(ValueError):
            runner.checkpoint_metrics(valid, 'v1', {'a', 'b'})

    def test_checkpoint_conservation_rejects_partial_logs_with_task_coverage(self):
        log = self.checkpoint_log(('a', 'a'))
        # Task coverage and all three event types remain present after removing
        # only the first repeated batch; count conservation catches the loss.
        lines = log.splitlines()
        del lines[1]
        with self.assertRaisesRegex(ValueError, 'counts do not balance'):
            runner.checkpoint_metrics('\n'.join(lines), 'v1', {'a'})
        for field in ('requests=1', 'groups=1', 'state_write_attempts=2', 'state_writes=2'):
            malformed = self.checkpoint_log().replace(field, field.split('=')[0] + '=99', 1)
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, 'counts do not balance'):
                runner.checkpoint_metrics(malformed, 'v1', {'a'})

    def test_disabled_checkpoint_values_are_missing_not_zero(self):
        metrics = runner.checkpoint_metrics('', 'v2', {'a'}, enabled=False)
        self.assertTrue(all(value is None for value in metrics.values()))
        fields = ('verified_mib_per_second', 'download_seconds', 'shutdown_ms',
                  'process_seconds', 'cpu_user_seconds', 'cpu_system_seconds',
                  'cpu_average_cores', 'peak_rss_bytes', *runner.METRICS)
        row = {'kind': 'v2', 'storage_layout': 'shared', 'checkpoint_timing': 'off',
               'tasks': 4, 'piece_kib': 256, 'warmup': False,
               **dict.fromkeys(fields, 1), **metrics}
        summary = runner.aggregate([row])[0]
        self.assertIsNone(summary['checkpoint_storage_atomic_sync_us'])

    def test_production_diff_includes_untracked_rust_but_excludes_harness(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            subprocess.run(['git', 'init', '-q', str(repo)], check=True)
            (repo / 'src').mkdir()
            tracked = repo / 'src/lib.rs'
            tracked.write_text('pub fn before() {}\n')
            subprocess.run(['git', 'add', 'src'], cwd=repo, check=True)
            subprocess.run(['git', '-c', 'user.name=Baseline Test', '-c',
                            'user.email=baseline@example.invalid', '-c', 'commit.gpgsign=false',
                            '-c', 'core.hooksPath=/dev/null', 'commit', '-qm', 'fixture'],
                           cwd=repo, check=True)
            tracked.write_text('pub fn after() {}\n')
            (repo / 'src/timing.rs').write_text('pub fn timing() {}\n')
            (repo / 'examples').mkdir()
            (repo / 'examples/harness.rs').write_text('fn main() {}\n')
            diff = runner.production_source_diff(repo).decode()
            self.assertIn('+pub fn after() {}', diff)
            self.assertIn('+pub fn timing() {}', diff)
            self.assertIn('new file mode', diff)
            self.assertNotIn('harness.rs', diff)

    @unittest.skipUnless(sys.platform in ('darwin', 'linux'), 'process groups require POSIX')
    def test_parent_sigterm_reaps_fixture(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            pidfile = directory / 'fixture.pid'
            child = f'import os,time; from pathlib import Path; Path({str(pidfile)!r}).write_text(str(os.getpid())); time.sleep(20)'
            wrapper = (f'import sys; sys.path.insert(0, {str(Path(__file__).parent)!r}); '
                       f'import run; from pathlib import Path; run.install_signal_handlers(); '
                       f'run.run_child([sys.executable, "-c", {child!r}], Path({tmp!r}), 30)')
            proc = subprocess.Popen([sys.executable, '-c', wrapper])
            try:
                deadline = time.monotonic() + 5
                while not pidfile.exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertTrue(pidfile.exists())
                child_pid = int(pidfile.read_text())
                proc.terminate()
                self.assertEqual(proc.wait(timeout=5), 143)
                with self.assertRaises(ProcessLookupError):
                    os.kill(child_pid, 0)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()

    @unittest.skipUnless(sys.platform in ('darwin', 'linux'), 'wait4 units are platform specific')
    def test_child_accounting_and_failure_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            result = runner.run_child([sys.executable, '-c', 'print("fixture")'], directory, 5)
            self.assertGreater(result['peak_rss_bytes'], 0)
            self.assertGreater(result['process_seconds'], 0)
            self.assertEqual((directory / 'stdout.jsonl').read_text().strip(), 'fixture')
            with self.assertRaises(RuntimeError):
                runner.run_child([sys.executable, '-c', 'raise SystemExit(7)'], directory, 5)
            with self.assertRaises(TimeoutError):
                runner.run_child([sys.executable, '-c', 'import time; time.sleep(20)'], directory, 0.05)


if __name__ == '__main__':
    unittest.main()
