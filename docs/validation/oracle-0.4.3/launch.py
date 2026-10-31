import hashlib,json,os,subprocess,sys
from pathlib import Path
old_process=Path('/proc/1003254/cmdline')
assert not old_process.exists() or b'/var/tmp/rb-oracle-deploy043-pk.py' not in old_process.read_bytes().split(b'\0')
old_rows=[json.loads(v) for v in Path('/var/tmp/rb-oracle-043-job-pk/output.jsonl').read_text().splitlines() if v.strip()]
assert old_rows[-1].get('status')=='failed' and old_rows[-1].get('rolled_back') is True
baseline=Path(old_rows[-1]['backup'])/'ready-before.json'
assert baseline.is_file()
job=Path('/var/tmp/rb-oracle-043-job-auth')
if job.exists():
 print(json.dumps({'job_exists':True,'pid_present':(job/'pid').exists()}),flush=True)
 if (job/'output.jsonl').exists():print((job/'output.jsonl').read_text()[-6000:],flush=True)
 raise SystemExit(0)
binary=Path('/var/tmp/rbittorrent-oracle-v043');new='8e7f3fb489e2d231eddd601cda42709085cfcc14b81024af4847c5192742172f';old='4d0f784525e6e9d9bfb71af7bc0e7ccade328cdee140b3233c27003391096201'
assert hashlib.sha256(binary.read_bytes()).hexdigest()==new
result=subprocess.run([sys.executable,'/var/tmp/rb-oracle-smoke043.py',str(binary)],capture_output=True,text=True,timeout=120)
assert result.returncode==0
report=json.loads(result.stdout);assert report['ok'] and all(report['checks'].values()) and len(report['checks'])==71 and report['candidate_sha256']==new
Path('/var/tmp/rb-v043-native-smoke.json').write_text(json.dumps(report)+'\n')
assert hashlib.sha256(Path('/opt/rbittorrent/rbittorrent-service').read_bytes()).hexdigest()==old
os.mkdir(job,0o700)
with (job/'output.jsonl').open('x') as out,(job/'error.log').open('x') as err:
 child=subprocess.Popen([sys.executable,'/var/tmp/rb-oracle-deploy043-auth.py','oracle',str(binary),new,old,'--startup-timeout','900','--ready-baseline',str(baseline)],stdin=subprocess.DEVNULL,stdout=out,stderr=err,start_new_session=True)
(job/'pid').write_text(str(child.pid)+'\n')
print(json.dumps({'started':True,'pid':child.pid,'oracle_native_checks_passed':71}),flush=True)
