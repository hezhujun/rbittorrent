import importlib.util
from pathlib import Path
import unittest
import subprocess
import threading
import time
import json
import tempfile
import hashlib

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

    def test_declared_minimum_accepts_serial_below_and_pipeline_at_boundary(self):
        serial = self.event(schema=2, pipeline=0, pipeline_ns=0, **dict.fromkeys(module.WORK_PHASES, 0))
        self.assertEqual(module.cancellation_event(serial, 'fixture', 'v1', 100, 1638400, 256, 512)['pipeline'], 0)
        for size in (512, 2048):
            self.assertEqual(module.cancellation_event(self.pipeline_event(), 'fixture', 'v1', 100, 1638400, size, 512)['pipeline'], 1)
        with self.assertRaisesRegex(ValueError, 'pipeline mode'):
            module.cancellation_event(self.pipeline_event(), 'fixture', 'v1', 100, 1638400, 256, 512)
        with self.assertRaisesRegex(ValueError, 'pipeline mode'):
            module.cancellation_event(serial, 'fixture', 'v1', 100, 1638400, 256)
        self.assertEqual(module.cancellation_event(self.event(), 'fixture', 'v1', 100, 1638400, 256, 512)['schema'], 1)

    def test_pipeline_minimum_cli_default_bounds_and_invalid_values(self):
        base = ['--binary', '/tmp/service', '--fixture-binary', '/tmp/fixture', '--output', '/tmp/out']
        self.assertEqual(module.parse_args(base).pipeline_min_kib, 1)
        self.assertEqual(module.parse_args(base).piece_kib, 16)
        for value in (1, 512, 2048):
            self.assertEqual(module.parse_args(base + ['--pipeline-min-kib', str(value)]).pipeline_min_kib, value)
        for value in ('0', '-1', '3', '4096', '1.5'):
            with self.subTest(value=value), self.assertRaises(SystemExit):
                module.parse_args(base + ['--pipeline-min-kib', value])

    def test_checkpoint_evidence_preserves_before_and_actual_after_hashes(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            original = hashlib.sha256(b'original checkpoint').hexdigest()
            changed = hashlib.sha256(b'changed checkpoint').hexdigest()
            before = {'file.bin.rbittorrent': original, '.rbittorrent/files.json': original}
            module.record_checkpoint_evidence(directory, before)
            evidence = json.loads((directory / 'checkpoint-sha256.json').read_text())
            self.assertEqual(evidence, {'schema_version': 1, 'path_base': 'fixture/download',
                'before_sha256': before, 'after_sha256': None, 'unchanged': None})
            for after in (dict(before), {**before, 'file.bin.rbittorrent': changed}):
                module.record_checkpoint_evidence(directory, before, after)
                evidence = json.loads((directory / 'checkpoint-sha256.json').read_text())
                self.assertEqual(evidence['before_sha256'], before)
                self.assertEqual(evidence['after_sha256'], after)
                self.assertEqual(evidence['unchanged'], before == after)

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





class SchemaThreeCancellationTests(unittest.TestCase):
    event = CancellationTraceTests.event
    pipeline_event = CancellationTraceTests.pipeline_event
    def schema3(self, **changes):
        fields = dict(schema=3, pipeline=1, pipeline_ns=100, elapsed_ns=110,
                      **dict.fromkeys(module.WORK_PHASES, 0))
        fields.update(work_read_ns=70, work_hash_ns=40, hash_jobs=2,
                      hash_queue_ns=8, hash_queue_max_ns=5,
                      hash_observe_ns=12, hash_observe_max_ns=7,
                      hash_run_max_ns=25, hash_lifecycle_ns=60)
        fields.update(changes)
        return self.event(**fields)

    def test_schema3_completed_jobs_or_one_unhashed_prefetch(self):
        for reads, considered in ((2, 3), (3, 4)):
            row = module.cancellation_event(self.schema3(pieces_read=reads, pieces_considered=considered,
                          read_attempts=4, opens=4, open_attempts=4), 'fixture', 'v1', 100, 1638400)
            self.assertEqual(row['hash_jobs'], 2)
        for change in (dict(hash_jobs=0), dict(hash_jobs=3), dict(hash_lifecycle_ns=61),
                       dict(hash_queue_max_ns=9), dict(hash_queue_max_ns=1), dict(work_read_ns=101)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                module.cancellation_event(self.schema3(**change), 'fixture', 'v1', 100, 1638400)

    def test_schema3_serial_and_mandatory_fields(self):
        for key in module.HASH_FIELDS:
            valid = self.schema3()
            missing = ' '.join(word for word in valid.split() if not word.startswith(key + '='))
            with self.subTest(missing=key), self.assertRaises(ValueError):
                module.cancellation_event(missing, 'fixture', 'v1', 100, 1638400)
        serial = self.schema3(pipeline=0, pipeline_ns=0, elapsed_ns=10,
                             **dict.fromkeys(module.WORK_PHASES, 0), **dict.fromkeys(module.HASH_FIELDS, 0))
        self.assertEqual(module.cancellation_event(serial, 'fixture', 'v1', 100, 1638400, 4096)['schema'], 3)
        for schema in (1, 2):
            log = self.event() if schema == 1 else self.pipeline_event()
            with self.assertRaises(ValueError):
                module.cancellation_event(log + ' hash_jobs=0', 'fixture', 'v1', 100, 1638400)




class SchemaFourCancellationTests(unittest.TestCase):
    event = CancellationTraceTests.event
    schema3 = SchemaThreeCancellationTests.schema3

    def schema4(self, **changes):
        fields=dict(schema=4,read_mode='blocking_piece',read_jobs=3,read_prepare_ns=4,
                    read_queue_ns=5,read_run_ns=72,read_observe_ns=3,read_lifecycle_ns=80,
                    pieces_considered=3,pieces_read=3,pieces_verified=2)
        fields.update(changes)
        return self.schema3(**fields)

    def test_cancel_counts_drained_read_and_one_prefetch(self):
        event=module.cancellation_event(self.schema4(), 'fixture','v1',100,1638400)
        self.assertEqual(event['read_jobs'],event['pieces_considered'])
        self.assertEqual(event['read_jobs']-event['hash_jobs'],1)
        for change in ({'read_jobs':2},{'read_jobs':4},{'read_lifecycle_ns':81},
                       {'read_prepare_ns':21},{'read_run_ns':69,'read_lifecycle_ns':77},
                       {'read_mode':'serial'},{'read_mode':'async'}):
            with self.subTest(change=change),self.assertRaises(ValueError):
                module.cancellation_event(self.schema4(**change),'fixture','v1',100,1638400)

    def test_read_numeric_fields_and_schema_boundary(self):
        for name in module.READ_FIELDS:
            for bad in ('nan',True,-1,2**64,1.5):
                with self.subTest(name=name,bad=bad),self.assertRaises(ValueError):
                    module.cancellation_event(self.schema4(**{name:bad}),'fixture','v1',100,1638400)
            missing=' '.join(word for word in self.schema4().split() if not word.startswith(name+'='))
            with self.subTest(missing=name),self.assertRaises(ValueError):
                module.cancellation_event(missing,'fixture','v1',100,1638400)
        for log in (CancellationTraceTests().event(),CancellationTraceTests().pipeline_event(),self.schema3()):
            for field in ('read_mode=blocking_piece', 'read_jobs=0'):
                with self.assertRaises(ValueError):
                    module.cancellation_event(log+' '+field,'fixture','v1',100,1638400)

    def test_serial_cancel_uses_no_read_jobs_or_clocks(self):
        serial=self.schema4(read_mode='serial',pipeline=0,pipeline_ns=0,elapsed_ns=10,
                            pieces_verified=3,**dict.fromkeys(module.WORK_PHASES,0),
                            **dict.fromkeys(module.HASH_FIELDS,0),**dict.fromkeys(module.READ_FIELDS,0))
        self.assertEqual(module.cancellation_event(serial,'fixture','v1',100,1638400,4096)['read_mode'],'serial')
        with self.assertRaises(ValueError):
            module.cancellation_event(serial.replace('read_run_ns=0','read_run_ns=1'),'fixture','v1',100,1638400,4096)


    def test_trace_accepts_quoted_mode_and_rejects_malformed_or_duplicate_mode(self):
        quoted=self.schema4(read_mode='"blocking_piece"')
        self.assertEqual(module.cancellation_event(quoted,'fixture','v1',100,1638400)['read_mode'],'blocking_piece')
        for log in (self.schema4(read_mode='"blocking_piece'), quoted+' read_mode=blocking_piece'):
            with self.assertRaises(ValueError):
                module.cancellation_event(log,'fixture','v1',100,1638400)




class NarrowReadCancellationTests(unittest.TestCase):
    def test_async_probe_has_no_blocking_read_counters(self):
        value=SchemaFourCancellationTests().schema4(read_mode='async_piece',**dict.fromkeys(module.READ_FIELDS,0))
        for size in (32,256,2048):
            row=module.cancellation_event(value,'fixture','v1',100,1638400,size)
            self.assertEqual(row['read_mode'],'async_piece')
            self.assertEqual(row['work_read_ns'],70)
        with self.assertRaises(ValueError):module.cancellation_event(value,'fixture','v1',100,1638400,16)
        for field in module.READ_FIELDS:
            broken=value.replace(field+'=0',field+'=1')
            with self.subTest(field=field),self.assertRaises(ValueError):
                module.cancellation_event(broken,'fixture','v1',100,1638400,256)
        broad=SchemaFourCancellationTests().schema4()
        with self.assertRaises(ValueError):module.cancellation_event(broad,'fixture','v1',100,1638400,256)
        self.assertEqual(module.cancellation_event(broad,'fixture','v1',100,1638400,256,1,2048)['read_mode'],'blocking_piece')

    def test_cancel_cli_records_default_and_validates_bound(self):
        base=['--binary','/tmp/service','--fixture-binary','/tmp/fixture','--output','/tmp/out']
        self.assertEqual(module.parse_args(base).blocking_read_max_kib,16)
        self.assertEqual(module.parse_args(base).piece_kib,16)
        for value in (1,16,32,2048):
            self.assertEqual(module.parse_args(base+['--blocking-read-max-kib',str(value)]).blocking_read_max_kib,value)
        for value in ('0','-1','3','4096','1.5'):
            with self.subTest(value=value),self.assertRaises(SystemExit):
                module.parse_args(base+['--blocking-read-max-kib',value])


    def test_cancel_main_passes_and_archives_declared_bound(self):
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary);service=root/'service';fixture=root/'fixture'
            service.write_bytes(b'service');fixture.write_bytes(b'fixture')
            def sample(binary,fixture_binary,directory,kind,mode,mib,delay_ms,piece_kib=16,pipeline_min_kib=1,blocking_read_max_kib=16):
                self.assertEqual(blocking_read_max_kib,32)
                return dict(kind=kind,mode=mode,blocking_read_max_kib=blocking_read_max_kib)
            with patch.object(module,'sample',side_effect=sample):
                module.main(['--binary',str(service),'--fixture-binary',str(fixture),'--output',str(root/'out'),
                             '--kinds','v1','--modes','stop','--blocking-read-max-kib','32'])
            summary=json.loads((root/'out/summary.json').read_text())
            self.assertEqual(summary['blocking_read_max_kib'],32)
            self.assertEqual(summary['results'][0]['blocking_read_max_kib'],32)


if __name__ == '__main__':
    unittest.main()
