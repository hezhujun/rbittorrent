from pathlib import Path
import hashlib,json,os,subprocess,sys
root=Path('/var/tmp/rb-files044');job=root/'oracle-job'
assert not job.exists()
for tool,name in [('smoke044.py','oracle-smoke.json'),('files044.py','oracle-files.json')]:
 r=subprocess.run([sys.executable,str(root/tool),str(root/'oracle-service')],capture_output=True,text=True,timeout=150)
 (root/(name+'.stderr')).write_text(r.stderr);assert r.returncode==0,(tool,r.stderr[-1500:])
 report=json.loads(r.stdout);assert report['ok'];(root/name).write_text(json.dumps(report,indent=2)+'\n')
 if tool=='smoke044.py':assert len(report['checks'])==71;Path('/var/tmp/rb-v044-native-smoke.json').write_text(json.dumps(report))
new=hashlib.sha256((root/'oracle-service').read_bytes()).hexdigest();old='8e7f3fb489e2d231eddd601cda42709085cfcc14b81024af4847c5192742172f'
assert hashlib.sha256(Path('/opt/rbittorrent/rbittorrent-service').read_bytes()).hexdigest()==old
job.mkdir(mode=0o700)
baseline=Path('/var/backups/rb-oracle-043-_4mzn1xb/ready-after.json');assert baseline.is_file()
with (job/'output.jsonl').open('x') as out,(job/'error.log').open('x') as err:
 p=subprocess.Popen([sys.executable,str(root/'deploy044.py'),'oracle',str(root/'oracle-service'),new,old,'--ready-baseline',str(baseline)],stdin=subprocess.DEVNULL,stdout=out,stderr=err,start_new_session=True)
(job/'pid').write_text(str(p.pid));print(json.dumps({'oracle_deployer_pid':p.pid,'native_checks':71,'file_progress_sample':True}),flush=True)
