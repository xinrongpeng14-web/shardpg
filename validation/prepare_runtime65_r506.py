"""Build an isolated legacy-compatible node65 test installation.
Copy the previously validated private runtime; replace only the copied extension
install SQL's three functions with the exact compatible definitions already
present on the live disposable test cluster. No node or shared install is changed.
This builds a legacy test package, not the current full source/DSO release.
"""
import hashlib,json,os,pathlib,re,socket,stat,subprocess,time,traceback
root=pathlib.Path('/work/scale-e2e-v8');assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert os.stat('/work').st_dev==os.stat('/').st_dev and pathlib.Path('/work').resolve()==pathlib.Path('/work')
for name in ('repeat-admit-node64-r502','check-error-output-r504','install-admission-r486'):
 assert json.loads((root/'evidence'/name/'result.json').read_text())['passed'],name
source=pathlib.Path('/work/pg-install-r458-legacy');target=pathlib.Path('/work/pg-install-r506-legacy')
assert source.is_dir() and source.resolve()==source and not target.exists() and not target.is_symlink()
assert target.parent.resolve()==target.parent and not target.is_relative_to(source) and not source.is_relative_to(target)
space=os.statvfs('/work');assert space.f_bavail*space.f_frsize>=1024*1024*1024
out=root/'evidence/prepare-runtime65-r506';out.mkdir(exist_ok=False)
r={'scope':__doc__,'source':str(source),'target':str(target),'started':time.time(),'steps':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str));p.replace(out/'result.json')
def sha(b):return hashlib.sha256(b).hexdigest()
try:
 save()
 # The target install must match the actual mapped files, not merely version
 # labels or paths, on all current voting postmasters.
 for node,base in ((1,pathlib.Path('/work/pg-install')),(2,pathlib.Path('/work/pg-install')),
                   (3,pathlib.Path('/work/pg-install')),(47,pathlib.Path('/work/pg-install')),(64,source)):
  pid=(root/f'node{node}/postmaster.pid').read_text().splitlines()[0]
  exe=pathlib.Path(os.readlink('/proc/'+pid+'/exe'));assert exe==base/'bin/postgres'
  assert sha(exe.read_bytes())==sha((source/'bin/postgres').read_bytes())
  maps=(pathlib.Path('/proc')/pid/'maps').read_text().splitlines()
  for name in ('pg_raft.so','pg_partdist.so','citus.so'):
   path=base/'lib/postgresql'/name;rows=[line.split() for line in maps if line.endswith(str(path))]
   assert rows and all(int(row[4])==path.stat().st_ino for row in rows),(node,name)
   assert sha(path.read_bytes())==sha((source/'lib/postgresql'/name).read_bytes()),(node,name)
 r['mapped_voters_match']=[1,2,3,47,64];save()
 copy=subprocess.run(['cp','-a','--reflink=auto',str(source),str(target)],capture_output=True,text=True,timeout=300)
 r['steps'].append({'step':'private_copy','returncode':copy.returncode,'stderr':copy.stderr});save();assert copy.returncode==0
 for opt in ('--bindir','--pkglibdir','--sharedir','--pgxs'):
  path=pathlib.Path(subprocess.check_output([str(target/'bin/pg_config'),opt],text=True).strip());assert path.is_relative_to(target),(opt,path)
 for n in ('pg_raft.so','pg_partdist.so','citus.so'):
  a=source/'lib/postgresql'/n;b=target/'lib/postgresql'/n
  assert not b.is_symlink() and not os.path.samefile(a,b) and sha(a.read_bytes())==sha(b.read_bytes())
  r.setdefault('libraries',{})[n]=sha(b.read_bytes())
 for p in target.rglob('*'):
  if p.is_symlink():assert not p.resolve(strict=False).is_relative_to(source),str(p)
 src=source/'share/postgresql/extension/pg_partdist--1.0.sql';dst=target/'share/postgresql/extension/pg_partdist--1.0.sql'
 assert src.is_file() and dst.is_file() and not dst.is_symlink() and not os.path.samefile(src,dst)
 original=src.read_bytes();assert dst.read_bytes()==original
 expected=json.loads((root/'evidence/align-node64-legacy-sql-r464/result.json').read_text())['functions']
 definitions={}
 for name,sig in (('partdist.drop_local_replicas','partdist.drop_local_replicas(integer,bigint[],text[])'),('partdist.prepared_branch_decision','partdist.prepared_branch_decision(oid,bigint,bigint)')):
  short=name.split('.')[1];value=(root/'evidence/diff-newnode-sql-r461'/f'{short}-voter.sql').read_text()
  assert sha(value.encode())==expected[sig]['expected_sha256'];definitions[name]=value.rstrip()+';'
 installed=json.loads((root/'evidence/install-admission-r486/result.json').read_text())
 add=(root/'evidence/install-admission-r486/new-function.sql').read_text()
 assert sha(add.encode())==installed['function_sha256'];definitions['shardpg.add_node']=add
 text=original.decode()
 for name,value in definitions.items():
  matches=list(re.finditer(r'CREATE OR REPLACE FUNCTION\s+'+re.escape(name)+r'\s*\(',text,re.I));assert len(matches)==1,(name,len(matches))
  start=matches[0].start();end=text.index('END $fn$;',start)+len('END $fn$;')
  old=text[start:end];assert old.count('CREATE OR REPLACE FUNCTION')==1
  text=text[:start]+value+text[end:]
  r.setdefault('functions',{})[name]={'old_sha256':sha(old.encode()),'new_sha256':sha(value.encode())}
  save()
 assert 'pg_raft_group_committed_prepare_candidates' not in text
 assert 'pg_raft_group_committed_prepare_candidates' not in (target/'share/postgresql/extension/pg_raft--1.0.sql').read_text()
 # Create an exclusive, non-symlink temp file inside the new private tree,
 # fsync it and atomically replace only that tree's extension script.
 parent=dst.parent;assert parent.resolve()==parent and parent.is_relative_to(target)
 tmp=parent/'pg_partdist--1.0.sql.r506-new';fd=os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o644)
 try:
  with os.fdopen(fd,'wb',closefd=False) as f:f.write(text.encode());f.flush();os.fsync(fd)
 finally:os.close(fd)
 assert not dst.is_symlink() and dst.resolve()==dst and sha(src.read_bytes())==sha(original)
 os.replace(tmp,dst);dirfd=os.open(parent,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
 try:os.fsync(dirfd)
 finally:os.close(dirfd)
 assert dst.read_text()==text and sha(src.read_bytes())==sha(original)
 r['original_sql_sha256']=sha(original);r['private_sql_sha256']=sha(text.encode());r['passed']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:r['finished']=time.time();save()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
