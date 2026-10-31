from pathlib import Path
import hashlib,json,os,re,subprocess,time,urllib.request,urllib.error
job=Path('/var/tmp/rb-oracle-043-job-auth')
rows=[json.loads(v) for v in (job/'output.jsonl').read_text().splitlines() if v.strip()];deployment=rows[-1]
assert deployment.get('status')=='deployed'
expected={'version':'0.4.3','commit':'34d5ee4d2216cd3a9f74e54fb9a802016ed9b5ea','dirty':False}
pid=subprocess.check_output(['systemctl','show','rbittorrent.service','-p','MainPID','--value'],text=True).strip()
assert hashlib.sha256((Path('/proc')/pid/'exe').read_bytes()).hexdigest()=='8e7f3fb489e2d231eddd601cda42709085cfcc14b81024af4847c5192742172f'
env=dict(v.split(b'=',1) for v in (Path('/proc')/pid/'environ').read_bytes().split(b'\0') if b'=' in v)
password=env[b'RBITTORRENT_SERVICE_PASSWORD'].decode();del env
request=urllib.request.Request('http://127.0.0.1:3000/api/v1/auth/login',data=json.dumps({'password':password}).encode(),headers={'Content-Type':'application/json'})
with urllib.request.urlopen(request,timeout=15) as response:token=json.load(response)['token']
def get(path,authenticated=True):
 request=urllib.request.Request('http://127.0.0.1:3000'+path,headers={'Authorization':'Bearer '+token} if authenticated else {})
 try:
  with urllib.request.urlopen(request,timeout=20) as response:return response.status,json.load(response)
 except urllib.error.HTTPError as error:return error.code,None
assert get('/api/v1/version')[1]==expected
startup=get('/api/v1/startup')[1];assert startup['phase']=='ready' and startup['failed']==0 and startup['completed']==startup['total']
tasks=get('/api/v1/torrents')[1];assert len(tasks)==deployment['task_count']
assert get('/api/v1/torrents',False)[0]==401
assert get('/api/v1/discovery/'+'a'*40+'/tracker-stats',False)[0]==401
stats=None
code,page=get('/api/v1/discovery')
if code==200 and page['items']:
 identity=page['items'][0]['id'];code,stats=get('/api/v1/discovery/'+identity+'/tracker-stats')
 if code!=200:stats={'http_status':code}
for i in range(2):
 state=subprocess.check_output(['systemctl','show','rbittorrent.service','-p','ActiveState','-p','Result','-p','NRestarts'],text=True)
 assert 'ActiveState=active' in state and 'Result=success' in state and 'NRestarts=0' in state
 if i==0:time.sleep(10)
logs=subprocess.check_output(['journalctl','-u','rbittorrent.service','_PID='+pid,'--no-pager','-o','cat'],text=True)
fatal=len(re.findall(r'panicked at|fatal runtime error|stack overflow',logs,re.I));assert fatal==0
report={'ok':True,'identity':expected,'pid':int(pid),'tasks':len(tasks),'startup':startup,'fatal_matches':fatal,'real_tracker_stats':stats,'anonymous_torrents':401,'anonymous_stats':401}
Path('/var/tmp/rb-v043-final.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report),flush=True)
