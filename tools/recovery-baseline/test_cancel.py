import importlib.util
from pathlib import Path
import unittest
import subprocess
import threading
import time

spec = importlib.util.spec_from_file_location('recovery_cancel', Path(__file__).with_name('cancel.py'))
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class CancellationTraceTests(unittest.TestCase):
    def event(self, **changes):
        fields = dict(schema=1, backend='v1', task_id='fixture', operation='add_file',
                      outcome='cancelled', elapsed_ns=10, pieces_considered=3,
                      pieces_read=2, pieces_verified=2, pieces_invalid=0,
                      bytes_read=32768, open_attempts=3, opens=3, read_attempts=3, read_errors=0,
                      checkpoint_attempts=0, checkpoint_writes=0,
                      **dict.fromkeys(module.PHASES, 1))
        fields.update(changes)
        return 'DEBUG rbittorrent::recovery_timing: recovery timing ' + ' '.join(f'{k}={v}' for k, v in fields.items())

    def test_accepts_real_partial_scan_geometry(self):
        self.assertEqual(module.cancellation_event(self.event(), 'fixture', 'v1', 100, 1638400)['pieces_read'], 2)

    def test_rejects_success_empty_or_completed_scans(self):
        for changes in [dict(outcome='ok'), dict(outcome='dropped'), dict(pieces_read=0),
                        dict(pieces_read=100), dict(schema=3), dict(checkpoint_writes=1),
                        dict(checkpoint_attempts=1), dict(task_id='other'), dict(read_ns=-1),
                        dict(elapsed_ns=11), dict(backend='v2'), dict(pieces_considered=1),
                        dict(pieces_verified=999), dict(pieces_invalid=999), dict(pieces_considered=4),
                        dict(bytes_read=1638401), dict(bytes_read=True), dict(opens=4),
                        dict(read_errors=4), dict(read_attempts=1), dict(read_attempts=4),
                        dict(open_attempts='NaN')]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                module.cancellation_event(self.event(**changes), 'fixture', 'v1', 100, 1638400)

    def pipeline_event(self, **changes):
        return self.event(schema=2, pipeline=1, pipeline_ns=10, elapsed_ns=20,
                          **dict.fromkeys(module.WORK_PHASES, 10), **changes)

    def test_pipeline_cancel_allows_one_prefetched_unclassified_read(self):
        log = self.pipeline_event(pieces_read=3, pieces_verified=2, pieces_considered=4,
                                  open_attempts=4, opens=4, read_attempts=4)
        row = module.cancellation_event(log, 'fixture', 'v1', 100, 1638400, 256)
        self.assertEqual(row['pieces_read'] - row['pieces_verified'], 1)
        self.assertEqual(row['pipeline'], 1)
        # Work intervals may overlap and exceed main elapsed; they are not added.
        self.assertGreater(sum(row[key] for key in module.WORK_PHASES), row['elapsed_ns'])
        for changes in (dict(pieces_verified=0), dict(pieces_verified=4), dict(pieces_considered=5)):
            broken = self.pipeline_event(pieces_read=3, open_attempts=5, opens=5, read_attempts=5, **changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                module.cancellation_event(broken, 'fixture', 'v1', 100, 1638400, 256)

    def test_schema2_fields_and_size_bound_are_strict(self):
        valid = self.pipeline_event()
        for key in ('pipeline', 'pipeline_ns', *module.WORK_PHASES):
            missing = ' '.join(word for word in valid.split() if not word.startswith(key + '='))
            with self.subTest(missing=key), self.assertRaises(ValueError):
                module.cancellation_event(missing, 'fixture', 'v1', 100, 1638400, 256)
        for broken in (valid.replace('pipeline=1', 'pipeline=true'), valid.replace('pipeline=1', 'pipeline=2'),
                       valid.replace('pipeline_ns=10', 'pipeline_ns=11'), valid.replace('work_hash_ns=10', 'work_hash_ns=-1')):
            with self.assertRaises(ValueError):
                module.cancellation_event(broken, 'fixture', 'v1', 100, 1638400, 256)
        with self.assertRaises(ValueError):
            module.cancellation_event(valid, 'fixture', 'v1', 100, 1638400, 4096)
        serial = self.event(schema=2, pipeline=0, pipeline_ns=0, **dict.fromkeys(module.WORK_PHASES, 0))
        self.assertEqual(module.cancellation_event(serial, 'fixture', 'v1', 100, 1638400, 4096)['pipeline'], 0)
        with self.assertRaises(ValueError):
            module.cancellation_event(serial.replace('work_hash_ns=0', 'work_hash_ns=1'), 'fixture', 'v1', 100, 1638400, 4096)
        with self.assertRaises(ValueError):
            module.cancellation_event(self.event() + ' pipeline=1', 'fixture', 'v1', 100, 1638400)

    def test_requires_exactly_one_event(self):
        for log in ['', self.event() + '\n' + self.event()]:
            with self.assertRaises(ValueError):
                module.cancellation_event(log, 'fixture', 'v1', 100, 1638400)

    def test_rejects_missing_phase(self):
        with self.assertRaises(ValueError):
            module.cancellation_event(self.event().replace('hash_ns=1', ''), 'fixture', 'v1', 100, 1638400)

    def test_requires_every_count_and_rejects_duplicate_fields(self):
        for field in ('bytes_read', 'open_attempts', 'opens', 'read_attempts', 'read_errors'):
            log = ' '.join(word for word in self.event().split() if not word.startswith(field + '='))
            with self.subTest(field=field), self.assertRaises(ValueError):
                module.cancellation_event(log, 'fixture', 'v1', 100, 1638400)
        with self.assertRaises(ValueError):
            module.cancellation_event(self.event() + ' bytes_read=32768', 'fixture', 'v1', 100, 1638400)

    def test_blocking_wait_uses_no_timeout_and_captures_completion(self):
        class Process:
            args = ['mock']
            def wait(self):
                self.observed = time.monotonic_ns()
        proc = Process()
        observed = module.wait_for_exit(proc, 1)
        self.assertGreaterEqual(observed, proc.observed)

    def test_wait_deadline_does_not_leave_the_mock_waiter_blocked(self):
        release = threading.Event()
        finished = threading.Event()
        class Process:
            args = ['mock']
            def wait(self):
                release.wait()
                finished.set()
        try:
            with self.assertRaises(subprocess.TimeoutExpired):
                module.wait_for_exit(Process(), .01)
        finally:
            release.set()
        self.assertTrue(finished.wait(1))

    def test_wait_error_is_propagated(self):
        class Process:
            args = ['mock']
            def wait(self):
                raise OSError('wait failed')
        with self.assertRaisesRegex(OSError, 'wait failed'):
            module.wait_for_exit(Process(), 1)


if __name__ == '__main__':
    unittest.main()
