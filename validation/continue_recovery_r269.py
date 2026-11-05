"""Install the matching repair build after normal quiescence; continue with
real original-branch, full-image and replay-resume verification. No business writes.
"""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/continue-recovery-r269';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
 for name in ('build-final-r266','quiesce-r267'):
  end=time.monotonic()+1800
  while True:
   p=root/'evidence'/name/'result.json';s=json.loads(p.read_text()) if p.exists() else {}
   assert not s.get('error'),(name,s.get('error'))
   if s.get('passed'):break
   assert time.monotonic()<end,name;time.sleep(5)
 for name in ('upgrade_recovery_r268','recover_original_images_r270'):
  command=['python3','/source/validation/'+name+'.py']
  with (out/(name+'.log')).open('w') as f:p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,timeout=5000)
  r['steps'].append({'command':command,'code':p.returncode});save();assert p.returncode==0,name
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
