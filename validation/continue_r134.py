"""Wait for the real original add retry, then run guarded node49 removal.
No failed result is overwritten and no safety precondition is bypassed.
"""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/continue-r134';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2));p.replace(out/'result.json')
save()
try:
 deadline=time.monotonic()+900
 while True:
  prior=json.loads((root/'evidence/resume-node49-admission-r134-r2/result.json').read_text())
  if prior.get('passed'):break
  assert not prior.get('error'),prior['error']
  assert time.monotonic()<deadline,'original add retry incomplete; preserve node'
  time.sleep(5)
 assert not (root/'evidence/remove-node-protocol-r134').exists()
 step={'script':'remove_node_protocol_r134.py','start':time.time()};r['steps'].append(step);save()
 with (out/'remove_node_protocol_r134.py.log').open('w') as log:
  p=subprocess.run(['python3','/source/validation/remove_node_protocol_r134.py'],stdout=log,stderr=subprocess.STDOUT,timeout=3600)
 step['code']=p.returncode;step['seconds']=time.time()-step['start'];save()
 assert p.returncode==0
 assert json.loads((root/'evidence/remove-node-protocol-r134/result.json').read_text())['passed']
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
