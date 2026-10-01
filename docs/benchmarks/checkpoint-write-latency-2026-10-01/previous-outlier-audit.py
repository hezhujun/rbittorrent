import datetime, hashlib, importlib.util, json, math, re, statistics
from pathlib import Path
root=Path('/tmp/rb-v1-batch-diagnostic-20261001')
repo=Path('/home/user/rbittorrent')
spec=importlib.util.spec_from_file_location('baseline',repo/'tools/download-baseline/run.py');runner=importlib.util.module_from_spec(spec);spec.loader.exec_module(runner)
rows={r['variant']:r for r in map(json.loads,(root/'results.jsonl').read_text().splitlines()) if r['artifact_directory'].startswith(('014','015'))}
previous=json.loads(Path('/tmp/rb-v1-batch-phase-current.json').read_text())
archived=json.loads((repo/'docs/benchmarks/v1-directory-batch-resolution-2026-10-01/phase-current.json').read_text())
assert previous==archived
out={'audit_status':'passed','pair':{'kind':'hybrid','storage_layout':'shared','tasks':1,'mib_per_task':64,'piece_kib':256,'checkpoint_timing':'on','iteration':2,'order':['before','after']},'methods':{'quantiles':'P50 median; P95/P99 sorted[floor(p*(n-1))], event distributions not run averages','event_position':'one-based emission index, not piece index; elapsed-from-first-storage is between end-of-event timestamps, not download start','atomic_population':'Each storage event sums two successful atomic writes (manifest and sidecar); no per-file/single-syscall latency recoverable','overlap':'caller/batch/storage/atomic levels overlap; never add nested times or claim exact wall-time attribution','timing':'awaited wall duration includes dispatch, queueing, filesystem work and resume scheduling; no isolated syscall or device timers'},'samples':{},'deltas':{},'findings':[]}
events_by={}
def dist(values):
 a=sorted(values);n=len(a)
 return {'events':n,'sum_us':sum(values),'mean_us':statistics.mean(values),'p50_us':statistics.median(values),'p95_us':a[math.floor(.95*(n-1))],'p99_us':a[math.floor(.99*(n-1))],'max_us':max(values)}
for variant,row in rows.items():
 d=root/row['artifact_directory'];raw=runner.load_fixture(d/'stdout.jsonl','hybrid',1,64,256,'shared','on');log=(d/'stderr.log').read_text();metrics=runner.session_metrics(log);metrics.update(runner.checkpoint_metrics(log,'hybrid',{t['task_id'] for t in raw['task_results']},True))
 assert all(row[k]==v for k,v in {**raw,**metrics}.items());assert row['failed_sessions']==0 and row['committed_bytes']==64*1048576
 events={k:[] for k in runner.CHECKPOINT_FIELDS}
 for lineno,line in enumerate(log.splitlines(),1):
  target='rbittorrent::checkpoint_timing: '
  if target not in line:continue
  body=line.split(target,1)[1];kind=next(k for k in events if f'checkpoint {k} timing' in body)
  pairs=re.findall(r'\b(\w+)=("[^"\n]*"|[^\s]+)',body)
  assert len(pairs)==len(dict(pairs))
  fields={k:(int(v) if v.isdecimal() else v.strip('"')) for k,v in pairs}
  events[kind].append({'index':len(events[kind])+1,'line':lineno,'timestamp':re.search(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+Z',line).group(0),**fields})
 assert all(len(events[k])==256 for k in events)
 first=datetime.datetime.fromisoformat(events['storage'][0]['timestamp'].replace('Z','+00:00'))
 for e in events['storage']:
  e['emission_seconds_since_first_storage']=(datetime.datetime.fromisoformat(e['timestamp'].replace('Z','+00:00'))-first).total_seconds()
  assert e['state_writes']==e['state_write_attempts']==2
 populations={kind:{field:dist([e[field] for e in values]) for field in runner.CHECKPOINT_FIELDS[kind] if field.endswith('_us')} for kind,values in events.items()}
 prev=next(s for s in previous['samples'] if s['artifact_directory']==row['artifact_directory'])
 for kind,phases in populations.items():
  for field,distribution in phases.items():
   assert all(prev['populations'][kind]['phases'][field][k]==v for k,v in distribution.items()),(kind,field)
 blocks=[]
 for start in range(0,256,16):
  block=events['storage'][start:start+16]
  blocks.append({'event_from':start+1,'event_to':start+16,'first_timestamp':block[0]['timestamp'],'last_timestamp':block[-1]['timestamp'],**{field:sum(e[field] for e in block) for field in populations['storage']}})
 sample={'artifact_directory':row['artifact_directory'],'stdout_sha256':hashlib.sha256((d/'stdout.jsonl').read_bytes()).hexdigest(),'stderr_sha256':hashlib.sha256((d/'stderr.log').read_bytes()).hexdigest(),'record':row,'populations':populations,'storage_16_event_blocks':blocks,'largest_storage_elapsed_events':sorted(events['storage'],key=lambda e:e['elapsed_us'],reverse=True)[:10],'largest_atomic_sync_events':sorted(events['storage'],key=lambda e:e['atomic_sync_us'],reverse=True)[:10]}
 out['samples'][variant]=sample;events_by[variant]=events
before=rows['before'];after=rows['after']
for key in ['download_seconds','aggregate_wall_seconds','process_seconds','setup_seconds','validation_seconds','shutdown_ms','payload_wait_us','payload_io_us','checkpoint_wait_us',*runner.CHECKPOINT_METRICS]:
 if before.get(key) is not None and after.get(key) is not None:
  out['deltas'][key]={'before':before[key],'after':after[key],'after_minus_before':after[key]-before[key]}
out['throughput_change_percent']=(after['verified_mib_per_second']/before['verified_mib_per_second']-1)*100
out['duration_change_percent']=(after['download_seconds']/before['download_seconds']-1)*100
out['storage_block_deltas']=[]
for a,b in zip(out['samples']['before']['storage_16_event_blocks'],out['samples']['after']['storage_16_event_blocks']):
 out['storage_block_deltas'].append({'event_from':a['event_from'],'event_to':a['event_to'],**{k:b[k]-a[k] for k in out['samples']['before']['populations']['storage']}})
out['diagnostic_residuals_us']={v:{'download_minus_session_payload_and_checkpoint':rows[v]['download_seconds']*1e6-rows[v]['payload_io_us']-rows[v]['checkpoint_wait_us'],'batch_minus_storage_and_resolution':rows[v]['checkpoint_batch_elapsed_us']-rows[v]['checkpoint_storage_elapsed_us']-rows[v]['checkpoint_batch_lock_resolve_us']} for v in rows}
out['findings']=[
 'Payload and checkpoint validation both pass; exactly 256 successful caller/batch/storage events and 512 successful state writes per run.',
 'Directory resolution aggregate improves by 59306 us; measured write-lock waits remain negligible (22 -> 81 us). These counters do not support a resource-lock-queue explanation for this pair.',
 'Download wall time increases 430422.709 us. Session checkpoint waits increase 266276 us and payload I/O waits increase 143410 us. Their numeric sum is 409686 us, a reconciliation observation rather than independent causal wall-time attribution.',
 'Storage elapsed increases 325252 us, primarily atomic write aggregate +315276 us; atomic sync awaited intervals contribute +265637 us and rename +41628 us. Read/decode and encode/prepare add 4823/4409 us.',
 'Slow atomic-sync events concentrate near the beginning of the after run; inspect indexed block and largest-event records. Emission positions are not guaranteed piece indices.',
 'Existing timers bracket await points. They cannot distinguish Tokio blocking-pool scheduling/queue delay, time inside the sync syscall, kernel/filesystem/device delay, and executor resume delay; nor identify which of the two state files dominates.',
 'This is one sequential before/after pair. It establishes where awaited time rose, not that batching caused the extra atomic or payload latency, and does not identify a host-wide cause.'
]
Path('/tmp/rb-write-latency-old-outlier.json').write_text(json.dumps(out,indent=2)+'\n')
print('audit passed; /tmp/rb-write-latency-old-outlier.json')
for v in ['before','after']:
 print(v,'storage/sync',out['samples'][v]['populations']['storage']['elapsed_us'],out['samples'][v]['populations']['storage']['atomic_sync_us'])
 print(v,'largest sync',[(e['index'],e['atomic_sync_us'],e['elapsed_us'],e['emission_seconds_since_first_storage']) for e in out['samples'][v]['largest_atomic_sync_events']])
print('first16 deltas',out['storage_block_deltas'][0]);print('all block sync deltas',[b['atomic_sync_us'] for b in out['storage_block_deltas']]);print('residuals',out['diagnostic_residuals_us'])
