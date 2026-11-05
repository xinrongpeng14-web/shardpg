"""Wait for the matching runtime's recovery and lock validation, then actual business and original migration closure. No concurrent compilation."""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/continue-closure-r338';out.mkdir(exist_ok=False);r={'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
 deadline=time.monotonic()+10000
 while True:
  p=root/'evidence/continue-recovery-r334/result.json'
  if p.exists():
   prior=json.loads(p.read_text())
   if prior.get('passed'):break
   assert not prior.get('error'),prior
  assert time.monotonic()<deadline,'matching original recovery still incomplete';time.sleep(10)
 for name in ('resume_native_r337','business_normal_r316','finish_migrations_r154'):
  command=['python3','/source/validation/'+name+'.py']
  with (out/(name+'.log')).open('w') as f:p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,timeout=12000)
  r['steps'].append({'command':command,'code':p.returncode});save();assert p.returncode==0,name
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
