"""Continue the same original read after single-open physical prefix recovery, only if real restart and response boundaries have passed."""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/continue-r255';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
 deadline=time.monotonic()+1800
 while True:
  recover=json.loads((root/'evidence/upgrade-recovery-r248/result.json').read_text())
  assert not recover.get('error'),recover.get('error')
  if recover.get('passed'):break
  assert time.monotonic()<deadline,'restart recovery has not completed';time.sleep(5)
 assert json.loads((root/'evidence/control-response-r243/result.json').read_text())['passed']
 name='resume_native_r254';command=['python3','/source/validation/'+name+'.py']
 with (out/(name+'.log')).open('w') as f:p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,timeout=4000)
 r['steps'].append({'command':command,'code':p.returncode});save();assert p.returncode==0,name
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
