"""Strictly sequential isolated recovery, real outcome and CLI acceptance."""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/cli-node57-r139-resume2/result.json').read_text())['passed']
assert json.loads((root/'evidence/build-r142/result.json').read_text())['passed']
out=root/'evidence/continue-r142';out.mkdir(exist_ok=False);r={'scope':__doc__,'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
 for script,timeout in [('quiesce_r142',1800),('upgrade_delivery_r142',2400),('fresh_extension_r142_resume',900),('business_vacu_r142',3600)]:
  item={'script':script,'at':time.time()};r['steps'].append(item);save()
  print('starting',script,flush=True)
  with (out/(script+'.log')).open('w') as f:
   p=subprocess.run(['python3','/source/validation/'+script+'.py'],stdout=f,stderr=subprocess.STDOUT,timeout=timeout)
  item['seconds']=time.time()-item['at'];item['code']=p.returncode;save();assert p.returncode==0,script
  print('passed',script,flush=True)
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
