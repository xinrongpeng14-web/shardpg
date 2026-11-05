"""Sequential build/recovery/acceptance in the one disposable fixture.
Never compile while dedicated instances run; never time out child cleanup.
"""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/continue-r167-resume';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2));p.replace(out/'result.json')
save()
try:
 for script in ('build_r167_resume','upgrade_recovery_r167','upgrade_name_retry_r167','admit_fault_target_r167_resume','node_name_retry_r167','prepare_fault_replicas_r149','native_delivery_fault_r143','business_quorum_r153','finish_migrations_r154'):
  if script=='build_r167_resume':assert all(not (root/f'node{n}/postmaster.pid').exists() for n in (1,2,3,47,49,51,57))
  x={'script':script,'at':time.time()};r['steps'].append(x);save();print('starting',script,flush=True)
  with (out/(script+'.log')).open('w') as f:p=subprocess.run(['python3','/source/validation/'+script+'.py'],stdout=f,stderr=subprocess.STDOUT)
  x['code']=p.returncode;x['seconds']=time.time()-x['at'];save();assert p.returncode==0,script
  print('passed',script,flush=True)
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
