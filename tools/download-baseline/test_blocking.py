import contextlib
import importlib.util
import io
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

HERE=Path(__file__).resolve().parent

def load(name,path):
    s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

impl=load('blocking_run',HERE/'blocking.py')
baseline=load('blocking_test_baseline',HERE/'run.py')
comparison=load('blocking_test_compare',HERE/'compare.py')
trace=load('blocking_test_trace',HERE/'blocking_trace.py')

class RunnerTests(unittest.TestCase):
    def test_every_mode_position_and_pair_order_are_balanced(self):
        for n in (1,2,3):
            cases=[{'kind':str(i)} for i in range(n)];plans=list(impl.schedule(cases,1,6))
            self.assertEqual(len(plans),7*n)
            for case in cases:
                rows=[p for p in plans if p['case']==case and not p['warmup']]
                self.assertEqual(len({tuple(p['order']) for p in rows}),6)
                for mode in impl.MODES:
                    self.assertEqual([sum(p['order'][i]==mode for p in rows) for i in range(3)],[2,2,2])
        with self.assertRaises(ValueError):list(impl.schedule([{}],0,4))

    def make_args(self,p):
        a=p/'normal';b=p/'diagnostic';a.write_bytes(b'a');b.write_bytes(b'b')
        return SimpleNamespace(normal_binary=a,diagnostic_binary=b,source_root=p,output=p/'out',kinds=['v1'],mib=1,piece_kib=256,checkpoint_timing='off',warmups=1,repetitions=6,timeout=30)

    def fake_child(self,command,directory,timeout,enabled):
        self.assertFalse(enabled)
        mode='diagnostic_on' if '--checkpoint-trace' in command else 'normal' if Path(command[0]).name=='normal' else 'diagnostic_off'
        sec={'normal':1,'diagnostic_off':2,'diagnostic_on':4}[mode]
        fixture=dict(schema_version=2,kind='v1',storage_layout='shared',tasks=1,mib_per_task=1,piece_kib=256,checkpoint_timing='off',total_verified_bytes=1048576,download_seconds=sec,shutdown_ms=1,task_results=[dict(task=0,task_id='a',verified_bytes=1048576,verified=True,checkpoint_complete=True)])
        (directory/'stdout.jsonl').write_text(json.dumps(fixture)+'\n')
        (directory/'stderr.log').write_text('peer session summary failed=false accepted_bytes=1048576 committed_bytes=1048576 payload_wait_us=0 payload_io_us=1 checkpoint_wait_us=2\n')
        if mode=='diagnostic_on':Path(command[-1]).write_text('{}')
        return dict(process_seconds=sec+.1,cpu_user_seconds=.2,cpu_system_seconds=.3,cpu_average_cores=.5/(sec+.1),peak_rss_bytes=1024)

    def run_fake(self,args,child=None,trace_reader=None):
        def fp(root,binary):return ({'binary':str(binary),'binary_sha256':impl.digest(binary)},b'')
        def read_trace(path,fixture):
            self.assertTrue(path.exists());self.assertEqual(fixture['total_verified_bytes'],1048576);return {'ok':True}
        with patch.object(comparison,'source_fingerprint',side_effect=fp),patch.object(baseline,'run_child',side_effect=child or self.fake_child),patch.object(trace,'load_trace',side_effect=trace_reader or read_trace),patch.object(impl.subprocess,'check_output',return_value='rustc fixture'),patch.object(impl.platform,'platform',return_value='test-platform'):
            impl.execute(args,baseline,trace,comparison)

    def test_complete_run_retains_warmups_and_validates_capture_only(self):
        with tempfile.TemporaryDirectory() as d:
            a=self.make_args(Path(d));self.run_fake(a)
            s=json.loads((a.output/'summary.json').read_text());self.assertEqual((s['samples'],s['warmup_samples'],s['verified_bytes']),(21,3,21*1048576))
            c=s['cases'][0];self.assertEqual([x['paired_change_median_percent'] for x in c['comparisons']],[-50,-50,-75])
            rows=[json.loads(l) for l in (a.output/'results.jsonl').read_text().splitlines()]
            self.assertEqual(sum(r['trace_summary_file'] is not None for r in rows),7)
            self.assertEqual(c['variants']['normal']['cpu_total_seconds']['median'],.5)
            self.assertTrue(all(len(r['raw_sha256'])==4 if r['mode']=='diagnostic_on' else len(r['raw_sha256'])==3 for r in rows))

    def test_capture_validation_failure_is_retained_and_stops(self):
        with tempfile.TemporaryDirectory() as d:
            a=self.make_args(Path(d))
            with self.assertRaisesRegex(ValueError,'invalid capture'):
                self.run_fake(a,trace_reader=lambda *args:(_ for _ in ()).throw(ValueError('invalid capture')))
            f=json.loads((a.output/'failure.json').read_text());self.assertEqual(f['sample']['mode'],'diagnostic_on');self.assertFalse((a.output/'summary.json').exists())
            rows=[json.loads(l) for l in (a.output/'results.jsonl').read_text().splitlines()];self.assertEqual(rows[-1]['status'],'failed')

    def test_invalid_session_and_unrequested_capture_rejected(self):
        for issue in ('session','capture'):
            with self.subTest(issue=issue),tempfile.TemporaryDirectory() as d:
                a=self.make_args(Path(d));a.warmups=0
                def child(command,directory,*rest):
                    result=self.fake_child(command,directory,*rest)
                    if issue=='session':(directory/'stderr.log').write_text((directory/'stderr.log').read_text().replace('failed=false','failed=true'))
                    else:(directory/'blocking.json').write_text('{}')
                    return result
                with self.assertRaises(ValueError):self.run_fake(a,child=child)
                self.assertTrue((a.output/'failure.json').exists())

    def test_duplicate_or_incomplete_formal_blocks_rejected(self):
        row=dict(kind='v1',storage_layout='shared',tasks=1,mib_per_task=1,piece_kib=256,checkpoint_timing='off',warmup=False,mode='normal',block=0,iteration=0,order=list(impl.MODES),artifact_directory='one',verified_mib_per_second=1,download_seconds=1,process_seconds=1,cpu_average_cores=1,peak_rss_bytes=1024,cpu_user_seconds=.2,cpu_system_seconds=.3)
        # Include each mode for metric calculation, but one duplicate must fail.
        rows=[dict(row,mode=m) for m in impl.MODES]
        with self.assertRaises(ValueError):impl.summarize(rows+[row])

    def test_cli_rejects_invalid_balance_and_nonfinite_timeout(self):
        with tempfile.TemporaryDirectory() as d,contextlib.redirect_stderr(io.StringIO()):
            p=Path(d);a=self.make_args(p);base=['--normal-binary',str(a.normal_binary),'--diagnostic-binary',str(a.diagnostic_binary),'--source-root',str(p),'--output',str(a.output)]
            for extra in (['--repetitions','4'],['--timeout','nan'],['--kinds','v1,v1'],['--mib','0'],['--piece-kib','48']):
                with self.subTest(extra=extra),self.assertRaises(SystemExit):impl.parse_args(base+extra)

if __name__=='__main__':unittest.main()
