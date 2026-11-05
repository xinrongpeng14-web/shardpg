"""Continue the original recovery, all-members-online VACU work and public migration/cleanup/removal stages only after full original-image proof passes."""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/continue-closure-r317';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
 deadline=time.monotonic()+5000
 while True:
  path=root/'evidence/continue-recovery-r309/result.json'
  recover=json.loads(path.read_text()) if path.exists() else {}
  assert not recover.get('error'),recover.get('error')
  if recover.get('passed'):break
  assert time.monotonic()<deadline,'restart recovery has not completed';time.sleep(5)
 assert json.loads((root/'evidence/control-response-r243/result.json').read_text())['passed']
 for name in ('resume_native_r311','business_normal_r316','finish_migrations_r154'):
  command=['python3','/source/validation/'+name+'.py']
  with (out/(name+'.log')).open('w') as f:p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,timeout=12000)
  r['steps'].append({'command':command,'code':p.returncode});save();assert p.returncode==0,name
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
