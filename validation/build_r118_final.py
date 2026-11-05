"""Resume r118 build after adding the missing sys/stat.h include; preserve the first compile failure."""
import json,pathlib,socket,shutil,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/build-r118/result.json').read_text())['steps'][0]['code']==0
assert all(not (root/f'node{n}/postmaster.pid').exists() for n in (1,2,3,47,49,51,57))
out=root/'evidence/build-r118-final';out.mkdir(exist_ok=False);r={'steps':[]}
try:
 for f in ('src/replay/shard_replay.c',):
  shutil.copyfile(pathlib.Path('/source/pg-partdist-src')/f,pathlib.Path('/work/pg-partdist-src-r118-recovery')/f)
 for label,args in [('build',['make','-C','/work/pg-partdist-src-r118-recovery','-j2','PG_CONFIG=/work/pg-install/bin/pg_config','SHARDPG_FAULT_TESTING=1']),('retired-storage',['python3','/work/pg-partdist-src-r118-recovery/test/test_retired_storage_io.py']),('replay-mapping',['python3','/work/pg-partdist-src-r118-recovery/test/test_replay_mapping_io.py'])]:
  t=time.monotonic()
  with (out/(label+'.log')).open('w') as log:p=subprocess.run(args,stdout=log,stderr=subprocess.STDOUT,timeout=600)
  r['steps'].append({'label':label,'code':p.returncode,'seconds':time.monotonic()-t});assert p.returncode==0,label
 r['passed']=True
finally:(out/'result.json').write_text(json.dumps(r,indent=2))
print(json.dumps(r))
