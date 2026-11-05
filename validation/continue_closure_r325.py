"""Continue the original recovery, all-members-online VACU work and public migration/cleanup/removal stages only after full original-image proof passes."""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/continue-closure-r325';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
 assert json.loads((root/'evidence/continue-recovery-r309/result.json').read_text()).get('error')
 assert json.loads((root/'evidence/continue-closure-r317/result.json').read_text()).get('error')
 assert json.loads((root/'evidence/control-response-r243/result.json').read_text())['passed']
 assert json.loads((root/'evidence/reconciliation-resume-r320/result.json').read_text())['passed']
 assert not (root/'evidence/native-r143-resume-r311').exists(), 'never repeat an executed business recovery test'
 r['previous_failure']='r321 archive fixture expected mode on historical v1 proof; no product/business operations began'
 for name in ('resume_native_r311','business_normal_r316','finish_migrations_r154'):
  command=['python3','/source/validation/'+name+'.py']
  with (out/(name+'.log')).open('w') as f:p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,timeout=12000)
  r['steps'].append({'command':command,'code':p.returncode});save();assert p.returncode==0,name
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
