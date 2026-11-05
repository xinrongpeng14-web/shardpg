"""Sequential private build, normal stop and original-directory recovery after two actual failed READs. No business writes repeated."""
import json,pathlib,socket,subprocess
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/continue-closure-r330/result.json').read_text()).get('error')
out=root/'evidence/continue-recovery-r334';out.mkdir(exist_ok=False);r={'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
try:
 for name in ('build_ack_window_r331','quiesce_r332','upgrade_recovery_r333','branch_repair_concurrency_r318'):
  command=['python3','/source/validation/'+name+'.py']
  with (out/(name+'.log')).open('w') as f:p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,timeout=9000)
  r['steps'].append({'command':command,'code':p.returncode});save();assert p.returncode==0,name
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
