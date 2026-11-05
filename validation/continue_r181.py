"""Continue original native recovery, real VACU durability and original migration closure.
Each script preserves its own commands, returns, state and failures. Never rerun
an existing business script or repeat a possibly committed business transaction.
"""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/continue-r181';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
 deadline=time.monotonic()+3600
 while True:
  previous=json.loads((root/'evidence/upgrade-recovery-r180/result.json').read_text())
  assert not previous.get('error'),previous.get('error')
  if previous.get('passed'):break
  assert time.monotonic()<deadline,'r180 upgrade did not finish';time.sleep(5)
 for name in ('resume_native_r181','business_quorum_r153','finish_migrations_r154'):
  command=['python3','/source/validation/'+name+'.py'];x={'name':name,'command':command,'at':time.time()};r['steps'].append(x);save()
  with (out/(name+'.log')).open('w') as f:p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT)
  x['code']=p.returncode;x['seconds']=time.time()-x['at'];save();assert p.returncode==0,name
  print(name,'PASS',flush=True)
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
