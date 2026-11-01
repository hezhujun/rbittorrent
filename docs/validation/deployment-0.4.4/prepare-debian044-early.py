from pathlib import Path
import hashlib,json,os,subprocess,sys,time
root=Path('/data/repository/user/work/rbittorrent-files-20261101')
for _ in range(2400):
 if (root/'debian-service').exists() and (root/'web-build.log').exists() and 'Build complete.' in (root/'web-build.log').read_text():break
 time.sleep(1)
else:raise RuntimeError('build deadline')
for tool,name in [('smoke044.py','debian-smoke.json'),('files044.py','debian-files.json')]:
 r=subprocess.run([sys.executable,str(root/tool),str(root/'debian-service')],capture_output=True,text=True,timeout=150)
 (root/(name+'.stderr')).write_text(r.stderr)
 assert r.returncode==0,(tool,r.stderr[-1500:])
 report=json.loads(r.stdout);assert report['ok'];(root/name).write_text(json.dumps(report,indent=2)+'\n')
 if tool=='smoke044.py':assert len(report['checks'])==71;Path('/var/tmp/rb-v044-native-smoke.json').write_text(json.dumps(report))
stage=Path('/home/user/.local/opt/rbittorrent/web044stage');assert not stage.exists()
subprocess.run(['cp','-a',str(root/'source/web'),str(stage)],check=True)
job=root/'debian-job';job.mkdir(mode=0o700)
new=hashlib.sha256((root/'debian-service').read_bytes()).hexdigest()
with (job/'output.jsonl').open('x') as out,(job/'error.log').open('x') as err:
 p=subprocess.Popen([sys.executable,str(root/'deploy044.py'),'debian',str(root/'debian-service'),new,'08a009fe7e0914effaa70a02a9af6800962d95b589ffc119492215338cbbc6de','--web-candidate',str(stage)],stdin=subprocess.DEVNULL,stdout=out,stderr=err,start_new_session=True)
(job/'pid').write_text(str(p.pid));print(json.dumps({'debian_deployer_pid':p.pid}),flush=True)
