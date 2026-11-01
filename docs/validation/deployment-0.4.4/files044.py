import hashlib,http.client,json,secrets,signal,socket,subprocess,sys,tempfile,time
from pathlib import Path
import smoke044 as smoke

def enc(v):
 if isinstance(v,int):return b'i'+str(v).encode()+b'e'
 if isinstance(v,str):v=v.encode()
 if isinstance(v,bytes):return str(len(v)).encode()+b':'+v
 if isinstance(v,list):return b'l'+b''.join(map(enc,v))+b'e'
 return b'd'+b''.join(enc(k)+enc(v[k]) for k in sorted(v))+b'e'
with tempfile.TemporaryDirectory(prefix='rb-files-044-') as d:
 root=Path(d);state=root/'data';state.mkdir();payload=state/'fixture'
 truth=b'abcdefghi';info={'name':'fixture','piece length':4,'private':1,'pieces':b''.join(hashlib.sha1(truth[i:i+4]).digest() for i in range(0,9,4)),'files':[{'length':3,'path':['a']},{'length':6,'path':['b']},{'length':0,'path':['empty']}]}
 torrent=enc({'announce':'http://127.0.0.1:9/announce','info':info});identity=hashlib.sha1(enc(info)).hexdigest()
 port=smoke.reserve_port();password=secrets.token_hex(24)
 child=subprocess.Popen([sys.argv[1],'--listen',f'127.0.0.1:{port}','--download-directory',str(state),'--dht-listen','127.0.0.1:0','--dht-bootstrap','127.0.0.1:9'],cwd=root,env=smoke.child_environment(root,password),stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
 try:
  for _ in range(250):
   assert child.poll() is None
   try:
    code,_=smoke.request(port,'/api/v1/health')
    if code==200:break
   except OSError:pass
   time.sleep(.1)
  code,login=smoke.request(port,'/api/v1/auth/login','POST',{'password':password});assert code==200;token=login['token']
  c=http.client.HTTPConnection('127.0.0.1',port,timeout=60);c.request('POST','/api/v1/torrents/upload',torrent,{'Content-Type':'application/x-bittorrent','Authorization':'Bearer '+token});r=c.getresponse();body=r.read();assert r.status==201,(r.status,body);c.close()
  for _ in range(100):
   code,detail=smoke.request(port,'/api/v1/torrents/'+identity,token=token)
   if code==200 and detail.get('files'):break
   time.sleep(.1)
  assert detail['files'],detail
  child.send_signal(signal.SIGINT);assert child.wait(timeout=25)==0
  payload.mkdir(exist_ok=True)
  (payload/'a').write_bytes(b'abc');(payload/'b').write_bytes(b'dxxxxx');(payload/'empty').write_bytes(b'')
  manifest=state/'.rbittorrent/files.json';saved=json.loads(manifest.read_text());saved[identity]['left']=0;saved[identity]['downloaded']=9;saved[identity]['finished_pieces']=[True,True,True];saved[identity]['verified_pieces']=[True,True,True];manifest.write_text(json.dumps(saved))
  child=subprocess.Popen(child.args,cwd=root,env=smoke.child_environment(root,password),stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
  for _ in range(250):
   assert child.poll() is None
   try:
    code,login=smoke.request(port,'/api/v1/auth/login','POST',{'password':password})
    if code==200:break
   except OSError:pass
   time.sleep(.1)
  token=login['token']
  for _ in range(300):
   code,startup=smoke.request(port,'/api/v1/startup',token=token)
   if code==200 and startup['phase']=='ready':break
   time.sleep(.1)
  assert startup['failed']==0 and startup['phase']=='ready',smoke.request(port,'/api/v1/torrents/'+identity,token=token)
  code,detail=smoke.request(port,'/api/v1/torrents/'+identity,token=token);assert code==200
  actual={f['path']:f['completedBytes'] for f in detail['files']};assert actual=={'a':3,'b':1,'empty':0},actual
  print(json.dumps({'ok':True,'cross_file_verified_bytes':actual,'candidate_sha256':hashlib.sha256(Path(sys.argv[1]).read_bytes()).hexdigest()}))
 finally:
  child.send_signal(signal.SIGINT)
  try:assert child.wait(timeout=25)==0
  except subprocess.TimeoutExpired:child.kill();child.wait();raise
