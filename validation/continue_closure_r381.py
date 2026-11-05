"""Wait for original-directory recovery, verify the already-committed r316 write,
then resume original migration requests. Never rerun the failed write workload.
Only the dedicated disposable fixture is authorized.
"""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/continue-closure-r381';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2));p.replace(out/'result.json')
try:
 end=time.monotonic()+9000
 while True:
  p=root/'evidence/continue-closure-r374/result.json'
  if p.exists():
   prior=json.loads(p.read_text())
   if prior.get('error'):break
   assert not prior.get('passed'),'preceding pipeline unexpectedly passed'
  assert time.monotonic()<end,'original recovery remains pending';time.sleep(10)
 for evidence in ('business-resume-r360','migration-target-restart-r343'):
  assert json.loads((root/'evidence'/evidence/'result.json').read_text())['passed']
 r['previous_completed_steps']=['business-resume-r360','migration-target-restart-r343'];save()
 for name in ('finish_migrations_r154',):
  command=['python3','/source/validation/'+name+'.py']
  item={'command':command,'started':time.time()};r['steps'].append(item);save()
  with (out/(name+'.log')).open('w') as f:
   p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,timeout=18000)
  item.update(code=p.returncode,finished=time.time());save();assert p.returncode==0,name
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
