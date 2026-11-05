"""Continue the original recovery, all-members-online VACU work and public migration/cleanup/removal stages only after full original-image proof passes."""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/continue-closure-r330';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
 assert json.loads((root/'evidence/continue-recovery-r309/result.json').read_text()).get('error')
 assert json.loads((root/'evidence/continue-closure-r317/result.json').read_text()).get('error')
 assert json.loads((root/'evidence/control-response-r243/result.json').read_text())['passed']
 assert json.loads((root/'evidence/reconciliation-resume-r320/result.json').read_text())['passed']
 assert '143361' in json.loads((root/'evidence/native-r143-resume-r311/result.json').read_text())['error']
 assert json.loads((root/'evidence/build-r326/result.json').read_text())['passed']
 r['previous_failure']='r311 original read failed during private compile; verify canonical ABORT and pending0, then retry only read with no build load'
 for name in ('resume_native_r329','business_normal_r316','finish_migrations_r154'):
  command=['python3','/source/validation/'+name+'.py']
  with (out/(name+'.log')).open('w') as f:p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,timeout=12000)
  r['steps'].append({'command':command,'code':p.returncode});save();assert p.returncode==0,name
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
