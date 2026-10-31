from pathlib import Path
import json
root=Path('/var/tmp')
result={'native_smoke':json.loads((root/'rb-v043-native-smoke.json').read_text())}
for name,folder in [('audit_attempt','rb-oracle-043-job'),('pk_attempt','rb-oracle-043-job-pk'),('auth_attempt','rb-oracle-043-job-auth')]:
 result[name]=[json.loads(v) for v in (root/folder/'output.jsonl').read_text().splitlines() if v.strip()]
if (root/'rb-v043-final.json').exists():result['final']=json.loads((root/'rb-v043-final.json').read_text())
print(json.dumps(result,indent=2))
