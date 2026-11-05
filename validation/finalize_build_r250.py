"""Finalize the r246 private build packaging and record the production prefix-copy boundary test; do not install or change running libraries."""
import json,pathlib,shutil,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/build-r246/result.json').read_text())['passed']
out=root/'evidence/build-final-r250';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
 shutil.copyfile('/source/pg-partdist-src/Makefile','/work/pg-partdist-src-r246-prefix-copy/Makefile')
 for name,command in (
  ('prefix-copy',['python3','/source/pg-raft-src/test/test_physical_verification_batch.py']),
  ('packaging',['make','-C','/work/pg-partdist-src-r246-prefix-copy','-j1','PG_CONFIG=/work/pg-install/bin/pg_config','SHARDPG_FAULT_TESTING=1'])):
  t=time.monotonic()
  with (out/(name+'.log')).open('w') as f:p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,timeout=90)
  r['steps'].append({'command':command,'code':p.returncode,'seconds':time.monotonic()-t});save();assert p.returncode==0
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
