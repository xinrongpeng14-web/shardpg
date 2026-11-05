"""Strictly sequential isolated recovery, real outcome and CLI acceptance."""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/recovery-observation-interrupted-r137/result.json').read_text())['verification_incomplete']
out=root/'evidence/continue-r138';out.mkdir(exist_ok=False);r={'scope':__doc__,'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
 for script,timeout in [('quiesce_r138',1800),('build_r138',900),('upgrade_prefix_r138',2400),('outcome_history_r138',1800),('fresh_extension_r138',900),('cli_node57_r138',4800)]:
  item={'script':script,'at':time.time()};r['steps'].append(item);save()
  print('starting',script,flush=True)
  with (out/(script+'.log')).open('w') as f:
   p=subprocess.run(['python3','/source/validation/'+script+'.py'],stdout=f,stderr=subprocess.STDOUT,timeout=timeout)
  item['seconds']=time.time()-item['at'];item['code']=p.returncode;save();assert p.returncode==0,script
  print('passed',script,flush=True)
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
