import pathlib,subprocess,json,shutil,importlib.util,sys
repo=pathlib.Path('/home/user/rbittorrent'); ref=pathlib.Path('/tmp/rb-v2-lock-reference-20260930'); out=pathlib.Path('/tmp/rb-v2-lock-balanced-20260930');out.mkdir()
shutil.copy2(repo/'tools/download-baseline/run.py',ref/'tools/download-baseline/run.py')
s=importlib.util.spec_from_file_location('baseline',repo/'tools/download-baseline/run.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
cases=[('isolated',1),('isolated',4),('shared',1),('shared',4)];rows=[];provenance={}
for iteration in range(-1,4):
 offset=max(iteration,0)%4
 for index,(layout,tasks) in enumerate(cases[offset:]+cases[:offset]):
  variants=['before','after'] if iteration%2==0 else ['after','before']
  for variant in variants:
   source=repo if variant=='after' else ref;name=f'{len(rows):03d}-{variant}-{layout}-t{tasks}';folder=out/name
   command=[sys.executable,str(source/'tools/download-baseline/run.py'),'--binary',f'/tmp/rb-v2-lock-{variant}-binary','--output',str(folder),'--kinds','v2','--storage-layouts',layout,'--checkpoint-timing','on','--mib','32','--tasks',str(tasks),'--piece-kib','256','--warmups','0','--repetitions','1']
   subprocess.run(command,cwd=source,check=True,stdout=subprocess.DEVNULL)
   meta=json.loads((folder/'metadata.json').read_text());fingerprint={k:meta[k] for k in ['git_head','production_dirty','production_diff_sha256','binary_sha256','runner_sha256','harness_sha256']}
   if variant in provenance:assert provenance[variant]['fingerprint']==fingerprint
   else:provenance[variant]={'fingerprint':fingerprint,'metadata':meta,'diff':(folder/'production.diff').read_text()}
   record=json.loads((folder/'results.jsonl').read_text());record.update(variant=variant,warmup=iteration<0,iteration=iteration,artifact_directory=name)
   assert record['checkpoint_event_schema']==(1 if variant=='before' else 2)
   assert record['checkpoint_lock_scope']==('global' if variant=='before' else 'resource')
   rows.append(record)
   with (out/'results.jsonl').open('a') as f:f.write(json.dumps(record,sort_keys=True)+'\n')
   print(name,'warmup' if iteration<0 else 'sample',round(record['verified_mib_per_second'],2),flush=True)
assert provenance['before']['fingerprint']['production_dirty'] is False
assert provenance['before']['fingerprint']['harness_sha256']==provenance['after']['fingerprint']['harness_sha256']
summary={'design':'one warmup and four formal pairs per case, rotating cases; each case has two before-after and two after-before formal pairs; wrapper warmup overrides nested runner one-sample marker','provenance':provenance,'variants':{v:m.aggregate([r for r in rows if r['variant']==v]) for v in ['before','after']}}
(out/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
