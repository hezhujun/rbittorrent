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
                  'cpu_average_cores', 'peak_rss_bytes', *runner.METRICS)
        def row(value, warmup=False, tasks=1):
            return {'kind': 'v1', 'tasks': tasks, 'piece_kib': 256, 'warmup': warmup,
                    **dict.fromkeys(fields, value)}
        summary = runner.aggregate([row(999, True), row(2), row(8), row(6), row(50, tasks=4)])
        self.assertEqual(summary[0]['samples'], 3)
        self.assertEqual(summary[0]['verified_mib_per_second'], {'median': 6, 'min': 2, 'max': 8})
        self.assertEqual(summary[1]['samples'], 1)

    def test_fixture_validation_rejects_partial_or_wrong_case(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'out.jsonl'
            result = {'kind': 'v2', 'tasks': 4, 'mib_per_task': 1, 'piece_kib': 256,
                      'total_verified_bytes': 4 * 1048576, 'download_seconds': 2, 'shutdown_ms': 0}
            result['task_results'] = [{'task': i, 'verified': True, 'checkpoint_complete': True,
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
            result['total_verified_bytes'] -= 1
            path.write_text(json.dumps(result) + '\n')
            with self.assertRaises(ValueError):
                runner.load_fixture(path, 'v2', 4, 1, 256)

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
