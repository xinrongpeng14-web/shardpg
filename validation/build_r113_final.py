"""Rebuild the final checked ingress source while all disposable nodes are stopped."""
import hashlib,json,pathlib,socket,subprocess,time
r=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (r/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert all(not (r/f'node{n}/postmaster.pid').exists() for n in (1,2,3,47,49,51,57))
assert json.loads((r/'evidence/component-retry-r113-r2/result.json').read_text())['passed']
out=r/'evidence/build-r113-final';out.mkdir(exist_ok=False)
src=pathlib.Path('/source/pg-raft-src/src/raft_consensus.c').read_bytes()
assert src==pathlib.Path('/work/pg-raft-src-r113-recovery/src/raft_consensus.c').read_bytes()
result={'scope':__doc__,'source_sha256':hashlib.sha256(src).hexdigest()}
start=time.monotonic()
try:
 with (out/'make.log').open('w') as f:
  p=subprocess.run(['make','-C','/work/pg-raft-src-r113-recovery','-j2','PG_CONFIG=/work/pg-install/bin/pg_config','SHARDPG_FAULT_TESTING=1'],stdout=f,stderr=subprocess.STDOUT,timeout=600)
 result['code']=p.returncode;assert p.returncode==0
 result['passed']=True
except BaseException as e:result['error']=repr(e);raise
finally:
 result['seconds']=time.monotonic()-start
 (out/'result.json').write_text(json.dumps(result,indent=2))
 print(json.dumps(result),flush=True)
