"""Run the two changed production-code component tests only after r338 ends.
No library installation, database connection, process signal or data-directory
mutation. Test files live in disposable /tmp within the designated container.
"""
import json,pathlib,socket,subprocess,time
assert socket.gethostname()=='118ac2a4668c'
root=pathlib.Path('/work/scale-e2e-v8');assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/ingress-heartbeat-components-r340';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[],'waiting_for':'r338 terminal result'}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2));p.replace(out/'result.json')
save()
try:
 while True:
  p=root/'evidence/continue-closure-r338/result.json'
  if p.exists():
   previous=json.loads(p.read_text())
   if previous.get('passed') or previous.get('error'):r['closure_terminal']=previous;break
  time.sleep(15)
 r.pop('waiting_for');save()
 for name in ('test_heartbeat_ack_deadline','test_append_prefix_guard'):
  command=['python3','/source/pg-raft-src/test/'+name+'.py']
  p=subprocess.run(command,capture_output=True,text=True,timeout=90)
  (out/(name+'.log')).write_text(p.stdout+p.stderr)
  r['steps'].append({'command':command,'code':p.returncode});save()
 r['passed']=all(x['code']==0 for x in r['steps']);assert r['passed'],r['steps']
except BaseException as e:r['error']=repr(e);raise
finally:save()
print(json.dumps({'passed':r['passed'],'evidence':str(out)}))
