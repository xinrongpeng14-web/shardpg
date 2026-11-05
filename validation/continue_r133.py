"""Sequence acceptance after the existing read-only continuation. No test may
start before its recorded prerequisite passed, and no failed operation is
blindly repeated. Runs only the sole explicitly marked disposable fixture.
"""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/continue-r133';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2));p.replace(out/'result.json')
try:
 deadline=time.monotonic()+900
 while True:
  prior=json.loads((root/'evidence/business-vacu-r129-resume3-r133/result.json').read_text())
  if prior.get('passed'):break
  assert not prior.get('error'),prior['error']
  assert time.monotonic()<deadline,'business continuation still incomplete; do not start removal'
  time.sleep(5)
 for name,evidence in (('business_replica_verify_r132.py','business-replica-verify-r132'),
                       ('remove_node_protocol_r130.py','remove-node-protocol-r130')):
  assert not (root/'evidence'/evidence).exists(),'original result already exists; do not repeat '+name
  step={'script':name,'start':time.time()};r['steps'].append(step);save()
  with (out/(name+'.log')).open('w') as log:
   p=subprocess.run(['python3','/source/validation/'+name],stdout=log,stderr=subprocess.STDOUT,timeout=3600)
  step['code']=p.returncode;step['seconds']=time.time()-step['start'];save()
  assert p.returncode==0,(name,p.returncode)
  assert json.loads((root/'evidence'/evidence/'result.json').read_text())['passed']
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
