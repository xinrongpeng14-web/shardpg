"""Continue only after original-directory recovery, then actual negative proof,
automatic reconciliation, VACU and real node/membership acceptance succeed.
Never kill a child fault cleanup with a parent timeout.
"""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/continue-r157';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
 end=time.monotonic()+2400
 while True:
  p=root/'evidence/upgrade-recovery-r157/result.json'
  if p.exists():
   d=json.loads(p.read_text());assert not d.get('error'),d.get('error')
   if d.get('passed'):break
  assert time.monotonic()<end,'original-directory recovery remains unconfirmed';time.sleep(5)
 for script in ('journal_lock_live_r157','abort_metadata_recovery_r157','business_vacu_r151','admit_fault_target_r148','prepare_fault_replicas_r149','native_delivery_fault_r143','business_quorum_r153','finish_migrations_r154'):
  x={'script':script,'at':time.time()};r['steps'].append(x);save();print('starting',script,flush=True)
  with (out/(script+'.log')).open('w') as f:
   p=subprocess.run(['python3','/source/validation/'+script+'.py'],stdout=f,stderr=subprocess.STDOUT)
  x['code']=p.returncode;x['seconds']=time.time()-x['at'];save();assert p.returncode==0,script
  print('passed',script,flush=True)
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
