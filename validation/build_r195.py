"""Offline private build for exact native-close verification and actual-role branch dispatch; no existing environment writes."""
import json,pathlib,shutil,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/quiesce-r195/result.json').read_text())['passed']
assert all(not (root/f'node{n}/postmaster.pid').exists() for n in (1,2,3,47,49,51,57))
out=root/'evidence/build-r195';out.mkdir(exist_ok=False)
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
  dest=pathlib.Path('/work')/(name+'-r195-decision-tail');assert not dest.exists()
  shutil.copytree(pathlib.Path('/work')/(name+'-r189-native-finish'),dest)
  changed=[]
  for source in (pathlib.Path('/source')/name).rglob('*'):
   if not source.is_file() or not (source.suffix in ('.c','.h','.sql','.py','.control') or source.name=='Makefile'):continue
   rel=source.relative_to(pathlib.Path('/source')/name);target=dest/rel
   if not target.exists() or source.read_bytes()!=target.read_bytes():
    target.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(source,target);changed.append(str(rel))
  r['changed_files'][name]=changed;save()
 for test in ('pg-raft-src/test/test_dtx_refresh_boundary.py','pg-partdist-src/test/test_native_clog_sync.py','pg-partdist-src/test/test_parwal_read_window.py','pg-partdist-src/test/test_parwal_batch_verification.py','pg-raft-src/test/test_native_result_boundary.py','pg-partdist-src/test/test_native_prepared_identity.py','pg-partdist-src/test/test_pending_verdict_dispatch.py','pg-partdist-src/test/test_replayed_verdict.py','pg-partdist-src/test/test_pending_branch_journal.py','pg-raft-src/test/test_replica_verification_barrier.py'):
  run(['python3','/source/'+test],pathlib.Path(test).stem)
 for name in ('pg-raft-src','pg-partdist-src'):
  run(['make','-C','/work/'+name+'-r195-decision-tail','-j1','PG_CONFIG=/work/pg-install/bin/pg_config','SHARDPG_FAULT_TESTING=1'],name)
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
