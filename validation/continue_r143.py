"""Wait for actual normal-flow completion, then run the prepared fault test."""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/continue-r143';out.mkdir(exist_ok=False)
r={'scope':__doc__,'started':time.time()}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
 deadline=time.monotonic()+3600
 while True:
  p=root/'evidence/continue-r142/result.json'
  state=json.loads(p.read_text())
  if state.get('passed'):break
  assert not state.get('error'),state.get('error')
  assert time.monotonic()<deadline,'normal-flow predecessor did not finish'
  time.sleep(5)
 r['predecessor_passed']=True;save();print('normal flow predecessor passed',flush=True)
 with (out/'native_delivery_fault_r143.log').open('w') as f:
  p=subprocess.run(['python3','/source/validation/native_delivery_fault_r143.py'],stdout=f,stderr=subprocess.STDOUT,timeout=3600)
 r['code']=p.returncode;save();assert p.returncode==0
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
