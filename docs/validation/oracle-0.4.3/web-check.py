import json,time,urllib.request,urllib.error,subprocess
from pathlib import Path
base='http://127.0.0.1:5173'
def get(path,identity=None):
 r=urllib.request.Request(base+path,headers={'x-rbittorrent-backend':identity} if identity else {})
 try:
  with urllib.request.urlopen(r,timeout=25) as v:
   raw=v.read();return v.status,json.loads(raw) if 'json' in v.headers.get('Content-Type','') else None
 except urllib.error.HTTPError as e:return e.code,None
version=get('/version.json')[1];assert version=={'version':'0.4.3','commit':'34d5ee4d2216cd3a9f74e54fb9a802016ed9b5ea','dirty':False}
assert all(get(p)[0]==200 for p in ['/','/discovery','/settings'])
backends=get('/api/backends')[1];assert len(backends)==2
rows=[]
for b in backends:
 checks={};errors=[]
 for attempt in range(2):
  try:
   h=get('/api/v1/health',b['id']);v=get('/api/v1/version',b['id']);t=get('/api/v1/torrents',b['id'])
   assert h[0]==200 and h[1]['status']=='ok' and v[0]==200 and t[0]==401
   checks={'health':h[0],'version':v[1],'anonymous_tasks':t[0]};break
  except Exception as e:errors.append(type(e).__name__);time.sleep(2)
 assert checks
 rows.append({'id':b['id'],'name':b['name'],'checks':checks,'failed_attempts':errors})
assert sorted(r['checks']['version']['version'] for r in rows)==['0.4.0','0.4.3']
for i in range(2):
 s=subprocess.check_output(['systemctl','--user','show','rbittorrent-web.service','-p','ActiveState','-p','NRestarts','-p','Result'],text=True)
 assert 'ActiveState=active' in s and 'NRestarts=0' in s and 'Result=success' in s
 if i==0:time.sleep(10)
report={'ok':True,'web':version,'backends':rows,'formal_browser_login_checked':False}
Path('/data/repository/user/work/rbittorrent-oracle-20261031/web-final.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report))
