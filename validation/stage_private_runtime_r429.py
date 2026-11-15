"""Stage validated extension build only into the new private install tree.
Never write the original /work/pg-install; do not restart or connect nodes.
A partial private stage is not usable until this exact result is passed.
"""
import hashlib,json,os,pathlib,socket,stat,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/isolated-runtime-r428/result.json').read_text())['passed']
build=json.loads((root/'evidence/build-prepare-candidates-r426/result.json').read_text());assert build['passed']
target=pathlib.Path('/work/pg-install-r428-isolated')
original=pathlib.Path('/work/pg-install')
# Neither the private root nor any component leading to it may resolve via a
# symlink. Reject an alias or nested path into the original installation.
for base in (target,original):
 for component in reversed((base,*base.parents)):
  info=component.lstat();assert not stat.S_ISLNK(info.st_mode),str(component)
  assert component.resolve(strict=True)==component,str(component)
 assert base.is_dir(),str(base)
assert target!=original and not target.is_relative_to(original) and not original.is_relative_to(target)
assert not os.path.samefile(target,original)
out=root/'evidence/stage-private-runtime-r429';out.mkdir(exist_ok=False);r={'scope':__doc__,'files':{}}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2));p.replace(out/'result.json')
def sha(data):return hashlib.sha256(data).hexdigest()
def checked_path(path):
 """Check every target component, including the leaf, without symlinks."""
 assert path.is_absolute() and path.is_relative_to(target) and path!=target
 current=target
 for part in path.relative_to(target).parts:
  assert part not in ('','.','..')
  current=current/part
  info=current.lstat();assert not stat.S_ISLNK(info.st_mode),str(current)
  assert current.resolve(strict=True)==current and current.resolve(strict=True).is_relative_to(target),str(current)
 assert stat.S_ISREG(path.lstat().st_mode),str(path)

def opened_path(fd,expected):
 # The descriptor pins the directory even if a pathname is changed between
 # checks. Refuse a renamed, symlinked, or detached directory before mutation.
 actual=pathlib.Path(os.readlink('/proc/self/fd/'+str(fd)))
 assert actual==expected and actual.resolve(strict=True)==expected,str(actual)
 assert actual==target or actual.is_relative_to(target),str(actual)

def write_atomic(dst,data):
 checked_path(dst)
 relative=dst.relative_to(target)
 flags=os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW
 descriptors=[]
 try:
  parent=os.open(target,flags);descriptors.append(parent);opened_path(parent,target)
  current=target
  for part in relative.parts[:-1]:
   current=current/part
   parent=os.open(part,flags,dir_fd=parent);descriptors.append(parent)
   opened_path(parent,current)
  name=relative.name;temp=name+'.r429-new'
  oldfd=os.open(name,os.O_RDONLY|os.O_NOFOLLOW,dir_fd=parent)
  try:
   oldstat=os.fstat(oldfd);assert stat.S_ISREG(oldstat.st_mode)
   with os.fdopen(oldfd,'rb',closefd=False) as f:old=f.read()
  finally:os.close(oldfd)
  # Never reuse or overwrite a partial temporary file from an earlier run.
  tempfd=os.open(temp,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600,dir_fd=parent)
  try:
   with os.fdopen(tempfd,'wb',closefd=False) as f:
    f.write(data);f.flush()
    os.fchmod(tempfd,0o755 if dst.suffix=='.so' else 0o644)
    os.fsync(tempfd)
  finally:os.close(tempfd)
  opened_path(parent,dst.parent)
  currentstat=os.stat(name,dir_fd=parent,follow_symlinks=False)
  assert stat.S_ISREG(currentstat.st_mode) and (currentstat.st_dev,currentstat.st_ino)==(oldstat.st_dev,oldstat.st_ino)
  os.replace(temp,name,src_dir_fd=parent,dst_dir_fd=parent)
  os.fsync(parent)
  opened_path(parent,dst.parent)
  checked_path(dst)
  verifyfd=os.open(name,os.O_RDONLY|os.O_NOFOLLOW,dir_fd=parent)
  try:
   verified=os.fstat(verifyfd)
   assert stat.S_ISREG(verified.st_mode)
   assert stat.S_IMODE(verified.st_mode)==(0o755 if dst.suffix=='.so' else 0o644)
   with os.fdopen(verifyfd,'rb',closefd=False) as f:assert f.read()==data
  finally:os.close(verifyfd)
  return sha(old)
 finally:
  for fd in reversed(descriptors):os.close(fd)
try:
 save()
 for d in pathlib.Path('/proc').iterdir():
  if not d.name.isdigit():continue
  try:args=(d/'cmdline').read_bytes().split(b'\0')
  except (FileNotFoundError,ProcessLookupError,PermissionError):continue
  assert not any(x.startswith(b'/work/pg-install-r428-isolated/bin/postgres') for x in args), 'private runtime already has a running postmaster'
 for name,digest in build['source_hashes'].items():
  project,relative=name.split('/',1);source=pathlib.Path('/source')/project/relative;copy=pathlib.Path('/work')/(project+'-r426-candidates')/relative
  assert sha(source.read_bytes())==digest and sha(copy.read_bytes())==digest,name
 files=[('/work/pg-raft-src-r426-candidates/pg_raft.so','lib/postgresql/pg_raft.so'),('/work/pg-partdist-src-r426-candidates/pg_partdist.so','lib/postgresql/pg_partdist.so'),('/work/pg-raft-src-r426-candidates/sql/pg_raft--1.0.sql','share/postgresql/extension/pg_raft--1.0.sql'),('/work/pg-partdist-src-r426-candidates/sql/pg_partdist--1.0.sql','share/postgresql/extension/pg_partdist--1.0.sql')]
 for origin,rel in files:
  src=pathlib.Path(origin);dst=target/rel;data=src.read_bytes();old=write_atomic(dst,data)
  r['files'][rel]={'source':origin,'previous_sha256':old,'sha256':sha(data)};save()
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
