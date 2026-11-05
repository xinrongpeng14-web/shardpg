"""Wait for the bounded old CLI attempt to finish before any restart/build."""
import json,pathlib,socket,subprocess,time
assert socket.gethostname()=='118ac2a4668c'
root=pathlib.Path('/work/scale-e2e-v8');assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
p=root/'evidence/continue-r165/result.json';end=time.monotonic()+1200
while True:
 r=json.loads(p.read_text())
 if r.get('error'):
  assert r['steps'][-1]['script']=='admit_fault_target_r165_resume' and r['steps'][-1]['code']!=0
  break
 assert not r.get('passed'),'old pipeline unexpectedly succeeded; inspect before restarting'
 assert time.monotonic()<end,'old request still active; leave it and its files intact'
 time.sleep(5)
subprocess.run(['python3','/source/validation/continue_r167.py'],check=True)
