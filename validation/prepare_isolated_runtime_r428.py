"""Prepare a relocatable private PostgreSQL installation for this fixture.
Read and copy the original install tree without modifying it or any node.
No extension install and no PostgreSQL process restart is performed here.
"""
import hashlib,json,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
source=pathlib.Path('/work/pg-install');target=pathlib.Path('/work/pg-install-r428-isolated')
assert source.is_dir() and not target.exists()
out=root/'evidence/isolated-runtime-r428';out.mkdir(exist_ok=False);r={'scope':__doc__,'source':str(source),'target':str(target),'steps':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2));p.replace(out/'result.json')
try:
 save();start=time.monotonic()
 with (out/'copy.log').open('x') as f:p=subprocess.run(['cp','-a','--reflink=auto',str(source),str(target)],stdout=f,stderr=subprocess.STDOUT,timeout=300)
 r['steps'].append({'label':'private-copy','code':p.returncode,'seconds':time.monotonic()-start});save();assert p.returncode==0
 cfg=target/'bin/pg_config';r['paths']={}
 for opt in ('--bindir','--pkglibdir','--sharedir','--pgxs'):
  p=pathlib.Path(subprocess.check_output([str(cfg),opt],text=True).strip());r['paths'][opt]=str(p);assert p.is_relative_to(target),(opt,p)
 foreign=[]
 for p in target.rglob('*'):
  if p.is_symlink():
   resolved=p.resolve(strict=False)
   if resolved.is_relative_to(source):foreign.append(str(p.relative_to(target)))
 r['symlinks_to_original']=foreign;assert not foreign,foreign
 r['libraries']={}
 for n in ('pg_raft.so','pg_partdist.so'):
  a=source/'lib/postgresql'/n;b=target/'lib/postgresql'/n
  assert a.is_file() and b.is_file() and not b.is_symlink()
  left=hashlib.sha256(a.read_bytes()).hexdigest();right=hashlib.sha256(b.read_bytes()).hexdigest();assert left==right
  r['libraries'][n]=right
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
