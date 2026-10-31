import importlib.util,io,json,urllib.error
s=importlib.util.spec_from_file_location('deploy',str(__import__('pathlib').Path(__file__).with_name('deploy.py')));m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
class Response(io.BytesIO):
 status=200
class Http:
 def __init__(self):self.logins=0;self.fail=None
 def open(self,r,timeout):
  assert timeout>0
  if r.full_url.endswith('/auth/login'):
   self.logins+=1;return Response(b'{"token":"fixture-new"}')
  if self.fail:raise urllib.error.HTTPError(r.full_url,self.fail,'fixture',{},None)
  if r.get_header('Authorization')!='Bearer fixture-new':raise urllib.error.HTTPError(r.full_url,401,'fixture',{},None)
  return Response(b'{"phase":"ready"}')
d=m.Deployment.__new__(m.Deployment);d.password='fixture';d.http=Http()
assert d.authenticated_request('/fixture','fixture-old')=={'phase':'ready'}
assert d.authenticated_request('/fixture','fixture-old')=={'phase':'ready'}
assert d.http.logins==1
d.http.fail=503
try:d.authenticated_request('/fixture','fixture-old')
except urllib.error.HTTPError as e:assert e.code==503
else:raise AssertionError('non401 suppressed')
print('auth_refresh_cached_token_and_non401: passed')
import tempfile,sqlite3,hashlib
from pathlib import Path
with tempfile.TemporaryDirectory() as root:
 p=Path(root);db=sqlite3.connect(p/'discovery.sqlite')
 db.executescript('CREATE TABLE torrents(id TEXT PRIMARY KEY,status TEXT,raw_info BLOB); CREATE INDEX discovery_ready_search ON torrents(status,id);')
 db.executemany('INSERT INTO torrents VALUES(?,?,?)',[('one','ready',b'old'),('two','ready',b'new')]);db.commit()
 baseline={'one':hashlib.sha256(b'old').hexdigest()}
 assert m.ready_inventory(p,baseline)==m.ready_inventory(p)
 db.execute('UPDATE torrents SET raw_info=? WHERE id=?',(b'changed','one'));db.commit()
 assert m.ready_inventory(p)['one']!=baseline['one']
 db.close()
print('baseline_supplement_and_final_full_rehash: passed')
