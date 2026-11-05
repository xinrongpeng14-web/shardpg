"""Install the built exact-completion fix, verify actual CLI resumption, then retry business acceptance after the earlier read-only failure. Never run compilation concurrently with this business test."""
import json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert json.loads((root/'evidence/build-r109/result.json').read_text())['passed']
assert json.loads((root/'evidence/quiesce-r109/result.json').read_text())['passed']
out=root/'evidence/continue-r109';out.mkdir(exist_ok=False);r={'scope':__doc__,'stages':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
 for stage in ('upgrade_completion_cli_r109','cli_node_resume_r109','business_vacu_r109'):
  x={'stage':stage,'start':time.time()};r['stages'].append(x);save()
  with (out/(stage+'.log')).open('w') as f:p=subprocess.run(['python3','/source/validation/'+stage+'.py'],stdout=f,stderr=subprocess.STDOUT,timeout=2200)
  x.update(code=p.returncode,seconds=time.time()-x['start']);save();print(stage,p.returncode,flush=True);assert p.returncode==0,stage
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
