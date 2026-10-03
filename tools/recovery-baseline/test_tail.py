import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('recovery_tail', Path(__file__).with_name('tail.py'))
tail = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tail)


class TailTests(unittest.TestCase):
    def test_slow_rule_requires_ratio_and_absolute_gap(self):
        self.assertFalse(tail.slow_sample(15_000_000, 10_000_000))
        self.assertFalse(tail.slow_sample(31_000_000, 22_000_000))
        self.assertTrue(tail.slow_sample(30_000_000, 20_000_000))

    def test_same_sample_decomposition_and_off_null(self):
        event = dict.fromkeys(tail.runner.PHASES, 0)
        event.update(schema=3, elapsed_ns=100, pipeline=1, pipeline_ns=80, other_ns=20,
                     **dict.fromkeys(tail.runner.WORK_PHASES, 0),
                     hash_jobs=2, hash_queue_ns=10, hash_queue_max_ns=7,
                     hash_observe_ns=20, hash_observe_max_ns=15, hash_run_max_ns=25,
                     hash_lifecycle_ns=70)
        event.update(work_hash_ns=40, work_read_ns=50)
        result = tail.decomposition({'recovery_event': event, 'elapsed_ns': 110})
        self.assertEqual(sum(result['exclusive_main_ns'].values()), 100)
        self.assertEqual(result['outer_minus_event_ns'], 10)
        self.assertEqual(result['overlapping_hash_lifecycle']['work_hash_ns'], 40)
        self.assertIsNone(tail.decomposition({'recovery_event': None, 'elapsed_ns': 110}))

    def fixture(self, directory, comparison='timing', warmups=0, schema=3, blocking_read_max_kib=None):
        directory = directory.resolve()
        from test_run import CASE, fixture, SchemaThreeTests, SchemaFourTests
        write = tail.runner.write_json
        binary = directory/'binary'; binary.write_bytes(b'frozen binary')
        source = directory/'source'; (source/'examples').mkdir(parents=True)
        (source/'examples/recovery_baseline.rs').write_text('// same harness')
        hashes = {'examples/recovery_baseline.rs': tail.runner.digest(source/'examples/recovery_baseline.rs')}
        proof = dict(source_root=str(source), git_head='a'*40, binary=str(binary),
                     binary_sha256=tail.runner.digest(binary), source_files=hashes,
                     source_sha256=hashlib.sha256(json.dumps(hashes, sort_keys=True).encode()).hexdigest(),
                     tracked_diff_sha256=hashlib.sha256(b'').hexdigest())
        matrix = directory/'matrix'; matrix.mkdir()
        plans = [dict(row, pair_index=index) for index,row in enumerate(tail.runner.schedule([CASE], warmups, 2))]
        write(matrix/'metadata.json', dict(schema_version=1, comparison=comparison, cache_condition='warm_after_fresh_prepare',
              provenance=dict(before=proof,after=proof), runner_sha256=tail.runner.digest(Path(tail.runner.__file__)),
              variants=dict(before='off',after='on' if comparison == 'timing' else 'off'), pipeline_min_kib=1, formal_order_balanced_per_case=True,
              discard_verified_payload=False, schedule=plans))
        if blocking_read_max_kib is not None:
            metadata=json.loads((matrix/'metadata.json').read_text())
            metadata['blocking_read_max_kib']=blocking_read_max_kib
            write(matrix/'metadata.json',metadata)
        for variant in ('before','after'):
            (matrix/f'{variant}-source.diff').write_bytes(b'')
        rows=[]; pairs=[]
        for plan in plans:
            pair=[]
            for ordinal,variant in enumerate(plan['order']):
                sample=matrix/f'{plan["pair_index"]:04d}-{ordinal}-{variant}'
                root=sample/'fixture'; (root/'download').mkdir(parents=True)
                (root/'source.torrent').write_bytes(b'torrent fixture')
                payload=root/'download/file-0.bin'; payload.write_bytes(b'x'*1048576)
                original=fixture('prepare', root); original['source_sha256']=tail.runner.digest(root/'source.torrent')
                write(root/'fixture.json',dict(original,payloads=[dict(relative_path='download/file-0.bin',length=1048576,sha256=tail.runner.digest(payload))]))
                resource=dict(exit_code=0,timed_out=False,interrupted=False,process_seconds=.01,cpu_user_seconds=.001,cpu_system_seconds=.002,peak_rss_bytes=1234)
                timing='on' if variant=='after' and comparison == 'timing' else 'off'
                event=(SchemaFourTests() if schema==4 else SchemaThreeTests()).fields() if timing=='on' else None
                if event and schema==4 and blocking_read_max_kib is not None and CASE['piece_kib'] > blocking_read_max_kib:
                    event.update(read_mode='async_piece',**dict.fromkeys(tail.runner.READ_FIELDS,0))
                result=fixture(root=root); result['source_sha256']=original['source_sha256']
                for stage in ('prepare','run','verify'):
                    path=sample/stage;path.mkdir()
                    command=[str(binary),stage,'--root',str(root)]
                    if stage=='prepare':
                        for name in ('kind','layout','condition','mib','piece_kib'):
                            command.extend(['--'+name.replace('_','-'),str(CASE[name])])
                    if stage=='run':command.extend(['--timing',timing])
                    stage_result=result if stage=='run' else dict(original,command=stage)
                    write(path/'stdout.jsonl',stage_result)
                    # Fixture stdout is exactly one JSON line.
                    (path/'stdout.jsonl').write_text(json.dumps(stage_result)+'\n')
                    stderr=json.dumps(dict(target=tail.runner.TARGET,level='DEBUG',fields=event))+'\n' if event and stage=='run' else ''
                    (path/'stderr.log').write_text(stderr)
                    write(path/'resources.json',resource);write(path/'command.json',command)
                row=dict(plan,variant=variant,timing=timing,directory=str(sample),status='success',**resource,
                         elapsed_ns=1000,cpu_seconds=.003,fixture=result,recovery_event=event,independent_verification_passed=True)
                write(sample/'result.json',row);tail.runner.append_json(matrix/'results.jsonl',row)
                rows.append(row);pair.append(row)
            paired=tail.runner.pair_results(plan,pair);pairs.append(paired);tail.runner.append_json(matrix/'pairs.jsonl',paired)
        summary=tail.runner.summarize(rows,pairs,len(rows));summary['completed']=True
        write(matrix/'summary.json',summary)
        return matrix

    def test_reparses_all_raw_stages_and_binds_sha(self):
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary))
            result=tail.analyze(matrix)
            self.assertEqual(result['formal_samples'],4)
            self.assertEqual(len(result['groups'][0]['slowest_on']),2)
            self.assertEqual(result['groups'][0]['slow_count'],0)
            self.assertIn('metadata.json',result['evidence_sha256'])
            raw=matrix/'0000-1-after/run/stderr.log'
            row=json.loads(raw.read_text());row['fields']['hash_jobs']=3;raw.write_text(json.dumps(row)+'\n')
            with self.assertRaises(ValueError):tail.analyze(matrix)

    def test_rejects_missing_duplicate_sample_and_changed_binary(self):
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary))
            path=matrix/'results.jsonl';old=path.read_text();path.write_text(old+old.splitlines()[0]+'\n')
            with self.assertRaises(ValueError):tail.analyze(matrix)
            path.write_text(old)
            (Path(temporary)/'binary').write_bytes(b'changed')
            with self.assertRaises(ValueError):tail.analyze(matrix)

    def test_rejects_cached_result_and_raw_stage_failure(self):
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary))
            path=matrix/'0000-0-before/result.json';row=json.loads(path.read_text());row['elapsed_ns']=999
            tail.runner.write_json(path,row)
            with self.assertRaises(ValueError):tail.analyze(matrix)
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary))
            path=matrix/'0000-0-before/verify/resources.json';row=json.loads(path.read_text());row['exit_code']=1
            tail.runner.write_json(path,row)
            with self.assertRaises(ValueError):tail.analyze(matrix)


    def test_discarded_payload_evidence_is_verified_without_payload(self):
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary))
            path=matrix/'metadata.json';metadata=json.loads(path.read_text());metadata['discard_verified_payload']=True
            tail.runner.write_json(path,metadata)
            for row in [json.loads(line) for line in (matrix/'results.jsonl').read_text().splitlines()]:
                tail.runner.discard_verified_payload(tail.runner.payload_discard_plan(row))
            report=tail.analyze(matrix)
            self.assertTrue(report['data_valid'])
            path=matrix/'0000-0-before/payload-retention.json'
            retention=json.loads(path.read_text());retention['retained_evidence_sha256']['fixture/source.torrent']='f'*64
            tail.runner.write_json(path,retention)
            with self.assertRaisesRegex(ValueError,'retention evidence SHA'):
                tail.analyze(matrix)

    def test_historical_off_and_warmups_do_not_gain_diagnostics(self):
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary), comparison='baseline', warmups=2)
            report=tail.analyze(matrix)
            self.assertEqual(report['formal_samples'],4)
            self.assertEqual(report['warmup_samples'],4)
            self.assertEqual(report['groups'][0]['slowest_on'],[])
            self.assertIsNone(report['groups'][0]['on_median_ns'])
            self.assertTrue(all(row['recovery_event'] is None for row in report['rows']))

    def test_analysis_rejects_noncanonical_evidence_and_modified_source(self):
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary))
            path=matrix/'0000-0-before/verify/stderr.log'
            target=matrix/'replacement.log';target.write_bytes(path.read_bytes());path.unlink();path.symlink_to(target)
            with self.assertRaisesRegex(ValueError,'noncanonical'):
                tail.analyze(matrix)
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary))
            (Path(temporary)/'source/examples/recovery_baseline.rs').write_text('// drift')
            with self.assertRaisesRegex(ValueError,'source file SHA'):
                tail.analyze(matrix)

    def test_cli_reports_all_samples_and_refuses_overwrite(self):
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary))
            output=Path(temporary)/'report'
            self.assertEqual(tail.main(['--input',str(matrix),'--output',str(output)]),0)
            report=json.loads((output/'report.json').read_text())
            self.assertEqual(len(report['rows']),4)
            self.assertIn('Worst pair:',(output/'report.md').read_text())
            with self.assertRaisesRegex(ValueError,'already exists'):
                tail.main(['--input',str(matrix),'--output',str(output)])


    def test_discard_manifest_cannot_omit_retained_checkpoint_sha(self):
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary))
            path=matrix/'metadata.json';metadata=json.loads(path.read_text());metadata['discard_verified_payload']=True
            tail.runner.write_json(path,metadata)
            for row in [json.loads(line) for line in (matrix/'results.jsonl').read_text().splitlines()]:
                (Path(row['directory'])/'fixture/download/state.json').write_text('{"checkpoint":true}')
                tail.runner.discard_verified_payload(tail.runner.payload_discard_plan(row))
            self.assertTrue(tail.analyze(matrix)['data_valid'])
            path=matrix/'0000-0-before/payload-retention.json'
            retention=json.loads(path.read_text());del retention['retained_evidence_sha256']['fixture/download/state.json']
            tail.runner.write_json(path,retention)
            with self.assertRaisesRegex(ValueError,'retention fixture evidence inventory'):
                tail.analyze(matrix)


    def test_schema4_report_labels_worker_read_scope_and_preserves_hash(self):
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary),schema=4)
            report=tail.analyze(matrix)
            same=report['groups'][0]['slowest_on'][0]['same_sample']
            self.assertEqual(same['read_mode'],'blocking_piece')
            self.assertEqual(same['read_work_scope'],'blocking_worker_wall')
            self.assertEqual(same['overlapping_read_lifecycle']['read_prepare_ns'],4)
            self.assertEqual(same['overlapping_read_lifecycle']['read_run_ns'],72)
            self.assertEqual(same['overlapping_hash_lifecycle']['hash_jobs'],4)
            self.assertIn('blocking_worker_wall',tail.markdown(report))
            self.assertIn('Overlapping read lifecycle',tail.markdown(report))
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary))
            same=tail.analyze(matrix)['groups'][0]['slowest_on'][0]['same_sample']
            self.assertIsNone(same['read_mode'])
            self.assertEqual(same['read_work_scope'],'async_await_wall')
            self.assertIsNone(same['overlapping_read_lifecycle'])

    def test_schema4_missing_or_wrong_mode_raw_event_is_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary),schema=4)
            path=matrix/'0000-1-after/run/stderr.log'
            event=json.loads(path.read_text());del event['fields']['read_mode'];path.write_text(json.dumps(event)+'\n')
            with self.assertRaises(ValueError):tail.analyze(matrix)


    def test_narrow_mode_scope_and_old_missing_declaration_are_independent(self):
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary),schema=4,blocking_read_max_kib=16)
            report=tail.analyze(matrix)
            same=report['groups'][0]['slowest_on'][0]['same_sample']
            self.assertEqual(same['read_mode'],'async_piece')
            self.assertEqual(same['read_work_scope'],'async_await_wall')
            self.assertTrue(all(value==0 for value in same['overlapping_read_lifecycle'].values()))
            self.assertEqual(same['overlapping_hash_lifecycle']['hash_jobs'],4)
            metadata=json.loads((matrix/'metadata.json').read_text());del metadata['blocking_read_max_kib']
            tail.runner.write_json(matrix/'metadata.json',metadata)
            with self.assertRaises(ValueError):tail.analyze(matrix)
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary),schema=4)
            same=tail.analyze(matrix)['groups'][0]['slowest_on'][0]['same_sample']
            self.assertEqual(same['read_mode'],'blocking_piece')
            self.assertEqual(same['read_work_scope'],'blocking_worker_wall')
            metadata=json.loads((matrix/'metadata.json').read_text());metadata['blocking_read_max_kib']=16
            tail.runner.write_json(matrix/'metadata.json',metadata)
            with self.assertRaises(ValueError):tail.analyze(matrix)


class ColdTailTests(unittest.TestCase):
    def fixture(self, directory, discarded=False):
        from test_run import FakeCacheProbe
        matrix=TailTests().fixture(directory)
        metadata=json.loads((matrix/'metadata.json').read_text())
        metadata.update(cache_mode='cold',cache_condition=tail.runner.CACHE_CONDITIONS['cold'],system='Linux',discard_verified_payload=discarded)
        tail.runner.write_json(matrix/'metadata.json',metadata)
        rows=[]
        for row in map(json.loads,(matrix/'results.jsonl').read_text().splitlines()):
            sample=Path(row['directory'])
            with patch.object(tail.runner,'LinuxCacheProbe',return_value=FakeCacheProbe()),patch.object(tail.runner.os,'fsync'):
                sha=tail.runner.prepare_cold_cache(sample,row['fixture'])
            row.update(cache_mode='cold',cache_preparation_sha256=sha,cache_run_requested_monotonic_ns=tail.runner.time.monotonic_ns())
            tail.runner.write_json(sample/'result.json',row);rows.append(row)
            if discarded:tail.runner.discard_verified_payload(tail.runner.payload_discard_plan(row))
        (matrix/'results.jsonl').write_text(''.join(json.dumps(row)+'\n' for row in rows))
        return matrix

    def test_cold_evidence_reparsed_and_retained_on_discard(self):
        for discarded in (False,True):
            with self.subTest(discarded=discarded),tempfile.TemporaryDirectory() as temporary:
                matrix=self.fixture(Path(temporary),discarded)
                report=tail.analyze(matrix)
                self.assertEqual(report['cache_mode'],'cold')
                self.assertIn('0000-0-before/cache-preparation.json',report['evidence_sha256'])
                self.assertIn('NFS server',report['limits'][0])
                self.assertIn('Cache: `cold`',tail.markdown(report))

    def test_bad_cold_receipts_rejected_even_with_updated_cached_sha(self):
        for corruption in ('residency','missing_file','inventory','total_pages','advice','timestamp','status','manifest_sha','source_sha','link','false_count'):
            with self.subTest(corruption=corruption),tempfile.TemporaryDirectory() as temporary:
                matrix=self.fixture(Path(temporary));sample=matrix/'0000-0-before';path=sample/'cache-preparation.json'
                receipt=json.loads(path.read_text());item=receipt['payloads'][0]
                if corruption=='residency':item['after']['resident_pages']=1
                elif corruption=='inventory':receipt['payloads']=[]
                elif corruption=='total_pages':item['after']['total_pages']-=1
                elif corruption=='advice':item['advice_length']-=1
                elif corruption=='timestamp':item['after']['observed_monotonic_ns']=item['advice_completed_monotonic_ns']-1
                elif corruption=='status':receipt['status']='failed'
                elif corruption=='manifest_sha':receipt['fixture_manifest_sha256']='a'*64
                elif corruption=='source_sha':receipt['source_sha256']='a'*64
                elif corruption=='link':item['stat']['nlink']=2
                elif corruption=='false_count':item['after']['resident_pages']=False
                tail.runner.write_json(path,receipt)
                row=json.loads((sample/'result.json').read_text());row['cache_preparation_sha256']=tail.runner.digest(path)
                tail.runner.write_json(sample/'result.json',row)
                if corruption=='missing_file':path.unlink()
                with self.assertRaises((ValueError,KeyError)):tail.analyze(matrix)

    def test_cold_sha_and_retention_entry_cannot_be_omitted(self):
        for corruption in ('sha','retention'):
            with self.subTest(corruption=corruption),tempfile.TemporaryDirectory() as temporary:
                matrix=self.fixture(Path(temporary),True);sample=matrix/'0000-0-before'
                if corruption=='sha':
                    path=sample/'result.json';value=json.loads(path.read_text());value['cache_preparation_sha256']='a'*64
                else:
                    path=sample/'payload-retention.json';value=json.loads(path.read_text());del value['retained_evidence_sha256']['cache-preparation.json']
                tail.runner.write_json(path,value)
                with self.assertRaises(ValueError):tail.analyze(matrix)

    def test_cache_mode_and_legacy_warm_are_distinct(self):
        with tempfile.TemporaryDirectory() as temporary:
            matrix=TailTests().fixture(Path(temporary));self.assertEqual(tail.analyze(matrix)['cache_mode'],'warm')
            metadata=json.loads((matrix/'metadata.json').read_text());metadata['cache_condition']=tail.runner.CACHE_CONDITIONS['cold']
            tail.runner.write_json(matrix/'metadata.json',metadata)
            with self.assertRaises(ValueError):tail.analyze(matrix)
        with tempfile.TemporaryDirectory() as temporary:
            matrix=self.fixture(Path(temporary));metadata=json.loads((matrix/'metadata.json').read_text())
            metadata.update(cache_mode='warm',cache_condition=tail.runner.CACHE_CONDITIONS['warm'])
            tail.runner.write_json(matrix/'metadata.json',metadata)
            with self.assertRaises(ValueError):tail.analyze(matrix)


    def test_explicit_new_warm_rows_remain_readable(self):
        with tempfile.TemporaryDirectory() as temporary:
            matrix=TailTests().fixture(Path(temporary))
            metadata=json.loads((matrix/'metadata.json').read_text());metadata['cache_mode']='warm'
            tail.runner.write_json(matrix/'metadata.json',metadata)
            rows=[]
            for row in map(json.loads,(matrix/'results.jsonl').read_text().splitlines()):
                row.update(cache_mode='warm',cache_preparation_sha256=None,cache_run_requested_monotonic_ns=None)
                tail.runner.write_json(Path(row['directory'])/'result.json',row);rows.append(row)
            (matrix/'results.jsonl').write_text(''.join(json.dumps(row)+'\n' for row in rows))
            self.assertEqual(tail.analyze(matrix)['cache_mode'],'warm')
