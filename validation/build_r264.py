"""Private build for verified follower replay resume and selected final outcome baseline. No install or running library mutation."""
import json,pathlib,shutil,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r210/result.json').read_text())['installed']
deadline=time.monotonic()+3600
while True:
 p=root/'evidence/reprovision-lock-r262/result.json'
 r=json.loads(p.read_text()) if p.exists() else {}
 if r.get('passed') or r.get('error'):break
 assert time.monotonic()<deadline;time.sleep(5)
out=root/'evidence/build-r264';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[],'changed_files':{}}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
def run(command,label):
 t=time.monotonic()
 with (out/(label+'.log')).open('w') as f:p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,timeout=900)
 r['steps'].append({'command':command,'code':p.returncode,'seconds':time.monotonic()-t});save()
 assert p.returncode==0,label
 print(label,'PASS',flush=True)
try:
 for name in ('pg-raft-src','pg-partdist-src'):
  dest=pathlib.Path('/work')/(name+'-r264-verified-resume');assert not dest.exists()
  shutil.copytree(pathlib.Path('/work')/(name+'-r257-image-outcomes'),dest)
  changed=[]
  for source in (pathlib.Path('/source')/name).rglob('*'):
   if not source.is_file() or not (source.suffix in ('.c','.h','.sql','.py','.control') or source.name=='Makefile'):continue
   rel=source.relative_to(pathlib.Path('/source')/name);target=dest/rel
   if not target.exists() or source.read_bytes()!=target.read_bytes():
    target.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(source,target);changed.append(str(rel))
  r['changed_files'][name]=changed;save()
 for name in ('pg-raft-src','pg-partdist-src'):
  run(['make','-C','/work/'+name+'-r264-verified-resume','-j1','PG_CONFIG=/work/pg-install/bin/pg_config','SHARDPG_FAULT_TESTING=1'],name)
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
