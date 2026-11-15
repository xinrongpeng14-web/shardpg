"""Build the current exact candidate-filter changes in disposable copies only.
No installation, postmaster signal, or mutation of user runtime occurs.
"""
import hashlib,json,pathlib,shutil,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/post-remove-read-resume-r419/result.json').read_text())['passed']
out=root/'evidence/build-prepare-candidates-r426';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[],'source_hashes':{}}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2));p.replace(out/'result.json')
def run(command,label,timeout=1200):
 t=time.monotonic()
 with (out/(label+'.log')).open('x') as stream:
  p=subprocess.run(command,stdout=stream,stderr=subprocess.STDOUT,timeout=timeout)
 r['steps'].append({'label':label,'command':command,'code':p.returncode,'seconds':time.monotonic()-t});save();assert p.returncode==0,label
 print(label,'PASS',flush=True)
try:
 save()
 for project in ('pg-raft-src','pg-partdist-src'):
  source=pathlib.Path('/source')/project;dest=pathlib.Path('/work')/(project+'-r426-candidates')
  assert not dest.exists()
  shutil.copytree(source,dest,ignore=shutil.ignore_patterns('.git','__pycache__','*.o','*.so','*.bc','*.pyc'))
  for p in source.rglob('*'):
   if p.is_file() and (p.suffix in ('.c','.h','.sql','.control') or p.name=='Makefile'):
    rel=p.relative_to(source);data=p.read_bytes();assert (dest/rel).read_bytes()==data
    r['source_hashes'][project+'/'+str(rel)]=hashlib.sha256(data).hexdigest()
  save()
 for project in ('pg-raft-src','pg-partdist-src'):
  run(['make','-C','/work/'+project+'-r426-candidates','-j1','PG_CONFIG=/work/pg-install/bin/pg_config','SHARDPG_FAULT_TESTING=1'],project)
 for test in ('pg-raft-src/test/test_committed_writer_filter.py',
              'pg-partdist-src/test/test_orphan_read_evidence.py',
              'pg-partdist-src/test/test_divergence_marker_bounds.py'):
  run(['python3','/source/'+test],pathlib.Path(test).stem,300)
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
