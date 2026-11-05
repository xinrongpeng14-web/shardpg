"""Wait for the matching build, then preserve/stop/recover the five original fixture directories. No business writes and no deployment outside this fixture."""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/continue-recovery-r348';out.mkdir(exist_ok=False);r={'steps':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2));p.replace(out/'result.json')
try:
 end=time.monotonic()+1200
 while True:
  p=root/'evidence/build-r342/result.json'
  if p.exists():
   prior=json.loads(p.read_text());assert not prior.get('error'),prior
   if prior.get('passed'):break
  assert time.monotonic()<end,'matching build not complete';time.sleep(10)
 for name in ('quiesce_r346','upgrade_recovery_r347'):
  command=['python3','/source/validation/'+name+'.py']
  with (out/(name+'.log')).open('w') as f:p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,timeout=9000)
  r['steps'].append({'command':command,'code':p.returncode});save();assert p.returncode==0,name
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
