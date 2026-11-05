"""Build heartbeat ACK timing and single-open follower prefix checking after the real business chain ends. Source copy only; no runtime installation. Partdist production code is unchanged from r331."""
import json,pathlib,shutil,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/ingress-heartbeat-components-r340/result.json').read_text())['passed']
prior=json.loads((root/'evidence/continue-closure-r338/result.json').read_text());assert prior.get('passed') or prior.get('error')
out=root/'evidence/build-r342';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[],'changed_files':{}}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
def run(command,label):
 t=time.monotonic()
 with (out/(label+'.log')).open('w') as f:p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,timeout=900)
 r['steps'].append({'command':command,'code':p.returncode,'seconds':time.monotonic()-t});save();assert p.returncode==0,label
 print(label,'PASS',flush=True)
try:
 for name in ('pg-raft-src','pg-partdist-src'):
  previous=pathlib.Path('/work')/(name+'-r331-ack-window');assert previous.is_dir()
  dest=pathlib.Path('/work')/(name+'-r342-prefix-heartbeat');shutil.copytree(previous,dest)
  changed=[]
  for source in (pathlib.Path('/source')/name).rglob('*'):
   if not source.is_file() or not(source.suffix in ('.c','.h','.sql','.py','.control') or source.name=='Makefile'):continue
   rel=source.relative_to(pathlib.Path('/source')/name);target=dest/rel
   if not target.exists() or source.read_bytes()!=target.read_bytes():
    target.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(source,target);changed.append(str(rel))
  r['changed_files'][name]=changed;save()
 for name in ('pg-raft-src',):
  run(['make','-C','/work/'+name+'-r342-prefix-heartbeat','-j1','PG_CONFIG=/work/pg-install/bin/pg_config','SHARDPG_FAULT_TESTING=1'],name)
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
