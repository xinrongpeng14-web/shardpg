"""Rebuild after the r277 rejection of historical coordinator-free local abort metadata.
Validate its bounded pre-baseline shape without granting decision authority.
No install or running library changes.
"""
import json,pathlib,shutil,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/build-r273/result.json').read_text())['passed']
out=root/'evidence/build-r284';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[],'changed_files':{}}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
def run(command,label):
 t=time.monotonic()
 with (out/(label+'.log')).open('w') as f:p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,timeout=900)
 r['steps'].append({'command':command,'code':p.returncode,'seconds':time.monotonic()-t});save();assert p.returncode==0,label
 print(label,'PASS',flush=True)
try:
 for name in ('pg-raft-src','pg-partdist-src'):
  dest=pathlib.Path('/work')/(name+'-r264-verified-resume');assert dest.is_dir()
  changed=[]
  for source in (pathlib.Path('/source')/name).rglob('*'):
   if not source.is_file() or not(source.suffix in ('.c','.h','.sql','.py','.control') or source.name=='Makefile'):continue
   rel=source.relative_to(pathlib.Path('/source')/name);target=dest/rel
   if not target.exists() or source.read_bytes()!=target.read_bytes():
    target.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(source,target);changed.append(str(rel))
  r['changed_files'][name]=changed;save()
 run(['python3','/source/pg-partdist-src/test/test_log_image_history_order.py'],'image-history-order')
 run(['python3','/source/pg-partdist-src/test/test_log_image_postbaseline.py'],'image-parser')
 for name in ('pg-raft-src','pg-partdist-src'):
  run(['make','-C','/work/'+name+'-r264-verified-resume','-j1','PG_CONFIG=/work/pg-install/bin/pg_config','SHARDPG_FAULT_TESTING=1'],name)
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
