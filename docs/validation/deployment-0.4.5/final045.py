from pathlib import Path
import hashlib,json,subprocess,time,urllib.request,urllib.error,sys
mode=sys.argv[1];root=Path(sys.argv[2]);job=root/('oracle-job' if mode=='oracle' else 'debian-job')
rows=[json.loads(v) for v in (job/'output.jsonl').read_text().splitlines() if v.strip()];deploy=rows[-1];assert deploy['status']=='deployed'
expected={'version':'0.4.5','commit':'ddf4ee6f1629fd7ccce899ee454cd312b74f99ab','dirty':False}
urllib.request.install_opener(urllib.request.build_opener(urllib.request.ProxyHandler({})))
ctl=['systemctl']+([] if mode=='oracle' else ['--user'])
def show():return subprocess.check_output(ctl+['show','rbittorrent.service','-p','MainPID','--value'],text=True).strip()
pid=show();assert int(pid)==deploy['new_pid'];assert hashlib.sha256((Path('/proc')/pid/'exe').read_bytes()).hexdigest()==deploy['new_sha256']
def get(path,token=None,port=3000):
 req=urllib.request.Request(f'http://127.0.0.1:{port}'+path,headers={'Authorization':'Bearer '+token} if token else {})
 try:
  with urllib.request.urlopen(req,timeout=20) as r:return r.status,json.load(r)
 except urllib.error.HTTPError as e:return e.code,None
assert get('/api/v1/version')[1]==expected and get('/api/v1/health')[1]=={'status':'ok'}
assert get('/api/v1/torrents')[0]==401
report={'ok':True,'identity':expected,'pid':int(pid),'task_count':deploy['task_count'],'formal_files_checked':False}
if mode=='oracle':
 env=dict(v.split(b'=',1) for v in (Path('/proc')/pid/'environ').read_bytes().split(b'\0') if b'=' in v);password=env[b'RBITTORRENT_SERVICE_PASSWORD'].decode();del env
 req=urllib.request.Request('http://127.0.0.1:3000/api/v1/auth/login',data=json.dumps({'password':password}).encode(),headers={'Content-Type':'application/json'})
 with urllib.request.urlopen(req,timeout=10) as r:token=json.load(r)['token']
 startup=get('/api/v1/startup',token)[1];assert startup['phase']=='ready' and startup['completed']==startup['total'] and startup['failed']==0
 tasks=get('/api/v1/torrents',token)[1];assert len(tasks)==deploy['task_count'];files=0
 statuses={t['id']:t['status'] for t in tasks};assert statuses['45c46812029fc043e269b2f050e5031778d07ed7']=='stopped'
 report['task_statuses']=statuses
 victim=next(t for t in tasks if t['id']=='45c46812029fc043e269b2f050e5031778d07ed7')
 assert victim['stopReason']=='user_stopped' and victim['leftBytes']==0 and victim['verifiedPieces']==871 and victim['selectedPieces']==871
 assert sum(v=='running' for v in statuses.values())==9
 report['previously_stuck_task']={k:victim[k] for k in ['id','status','stopReason','leftBytes','verifiedPieces','selectedPieces']}
 for task in tasks:
  code,detail=get('/api/v1/torrents/'+task['id'],token);assert code==200
  for f in detail['files']:assert type(f['completedBytes']) is int and 0<=f['completedBytes']<=f['size'];files+=1
 report.update(formal_files_checked=True,file_rows=files,startup=startup)
else:assert get('/version.json',port=5173)[1]==expected
for i in range(2):
 assert show()==pid
 s=subprocess.check_output(ctl+['show','rbittorrent.service','-p','ActiveState','-p','Result','-p','NRestarts'],text=True)
 assert 'ActiveState=active' in s and 'Result=success' in s and 'NRestarts=0' in s
 if i==0:time.sleep(10)
(root/'final.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report),flush=True)
