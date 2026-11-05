"""Finalize the r257 private build with post-baseline parsing and per-group recovery lock fault instrumentation; do not install or change running libraries."""
import json,pathlib,shutil,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
deadline=time.monotonic()+1800
while True:
 b=json.loads((root/'evidence/build-r257/result.json').read_text())
 assert not b.get('error'),b.get('error')
 if b.get('passed'):break
 assert time.monotonic()<deadline;time.sleep(5)
out=root/'evidence/build-final-r260';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
 for rel in ('src/replay/replica_log_image.c','src/wal/shard_fileset.c','src/pg_partdist.c','include/shard_fileset.h'):
  shutil.copyfile('/source/pg-partdist-src/'+rel,'/work/pg-partdist-src-r257-image-outcomes/'+rel)
 for name,command in (
  ('image-parser',['python3','/source/pg-partdist-src/test/test_log_image_postbaseline.py']),
  ('packaging',['make','-C','/work/pg-partdist-src-r257-image-outcomes','-j1','PG_CONFIG=/work/pg-install/bin/pg_config','SHARDPG_FAULT_TESTING=1'])):
  t=time.monotonic()
  with (out/(name+'.log')).open('w') as f:p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,timeout=900)
  r['steps'].append({'command':command,'code':p.returncode,'seconds':time.monotonic()-t});save();assert p.returncode==0
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
