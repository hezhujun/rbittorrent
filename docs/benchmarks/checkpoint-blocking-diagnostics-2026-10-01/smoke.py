import importlib.util,json,sys
from pathlib import Path
repo=Path('/home/user/rbittorrent')
def load(n,p):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
base=load('base',repo/'tools/download-baseline/run.py'); trace=load('trace',repo/'tools/download-baseline/blocking_trace.py')
out=Path(sys.argv[1]);out.mkdir();rows=[]
for kind in ('v1','hybrid','v2'):
 for tasks in (1,4):
  for mode in ('normal','diagnostic_off','diagnostic_on'):
   p=out/f'{len(rows):02d}-{kind}-{tasks}-{mode}';p.mkdir()
   binary='/tmp/rb-blocking-normal-binary' if mode=='normal' else '/tmp/rb-blocking-diagnostic-binary'
   cmd=[binary,'--kind',kind,'--tasks',str(tasks),'--mib','1','--piece-kib','256','--storage-layout','shared','--checkpoint-timing','off']
   if mode=='diagnostic_on':cmd+=['--checkpoint-trace',str(p/'blocking.json')]
   (p/'command.json').write_text(json.dumps(cmd)+'\n');resource=base.run_child(cmd,p,120,False)
   fixture=base.load_fixture(p/'stdout.jsonl',kind,tasks,1,256,'shared','off');metrics=base.session_metrics((p/'stderr.log').read_text())
   assert metrics['failed_sessions']==0 and metrics['committed_bytes']==fixture['total_verified_bytes']
   summary=trace.load_trace(p/'blocking.json',fixture) if mode=='diagnostic_on' else None
   rows.append(dict(kind=kind,tasks=tasks,mode=mode,fixture=fixture,resources=resource,trace=summary))
   with (out/'results.jsonl').open('a') as f:f.write(json.dumps(rows[-1])+'\n')
   print(p.name, 'ok', flush=True)
(out/'summary.json').write_text(json.dumps(dict(runs=len(rows),verified_bytes=sum(r['fixture']['total_verified_bytes'] for r in rows)))+'\n')
