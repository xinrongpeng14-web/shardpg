"""Restart only the five marked fixture nodes using staged private binaries.
Preserve node identities, committed CRC-verified prefixes and original dtx
outcome. Never modify /work/pg-install or stop node48 or other environments.
"""
import hashlib,json,os,pathlib,re,shlex,socket,stat,subprocess,time
import psycopg2
from read_durable_prefix_r391 import prefix as read_prefix
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert pathlib.Path('/.dockerenv').exists()
assert stat.S_ISDIR(os.lstat(root).st_mode) and root.resolve(strict=True)==root
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/post-remove-read-resume-r419/result.json').read_text())['passed']
staged=json.loads((root/'evidence/stage-private-runtime-r429/result.json').read_text());assert staged['passed']
build=json.loads((root/'evidence/build-prepare-candidates-r426/result.json').read_text());assert build['passed']
prior=json.loads((root/'evidence/finish-remove-only-r405/result.json').read_text());assert prior['passed']
pg='/work/pg-install-r428-isolated/bin';oldpg='/work/pg-install/bin';ports={1:18732,2:18733,3:18734,47:18747,51:18751}
out=root/'evidence/private-runtime-restart-r430';output_created=False
r={'scope':__doc__,'calls':[],'commands':[],'inventory':{},'restores':[],
   'sql_install':{},'runtime_maps':{},'attempted_stops':[],
   'uncertain_starts':[],'uncertain_stops':[]};connections={};private_transition=False
fields=('generation','config_index','config_term','phase','committed_voters','learners','effective_old_voters','effective_new_voters')
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  c=connections.get(n)
  if c is None or c.closed:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r430-private-runtime');c.autocommit=True;connections[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};c=connections.pop(n,None)
  if c:c.close()
  raise
 finally:x['seconds']=time.time()-x['at'];save()
def ready(n,s,args=()):
 deadline=time.monotonic()+900
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in (None,'55000','55P03','57014','08006','08001') or time.monotonic()>deadline:raise
   time.sleep(5)
def wait_for_no_busy(n):
 # Internal RPCs can be briefly active. Wait for a quiet observation instead
 # of killing or categorically exempting any application or SQL statement.
 deadline=time.monotonic()+120
 while True:
  busy=ready(n,"SELECT pid,application_name,state FROM pg_stat_activity WHERE backend_type='client backend' "
               "AND pid<>pg_backend_pid() AND (state IS DISTINCT FROM 'idle' OR xact_start IS NOT NULL)")
  if not busy:return
  assert time.monotonic()<deadline,(n,'client transaction or request still in flight',busy)
  time.sleep(2)
def within(path,base,must_exist=False):
 """Resolve symlinks; reject any path that escapes the authorized directory."""
 p=pathlib.Path(path)
 if not p.is_absolute():p=base/p
 resolved=p.resolve(strict=must_exist)
 assert resolved.is_relative_to(base),(str(p),'outside authorized directory',str(resolved))
 return resolved
def validate_mounts():
 # The only allowed target is the original container overlay, not a bind
 # mount of host data. Refuse even nested/bind mounts sharing the same st_dev.
 assert stat.S_ISDIR(os.lstat(root).st_mode) and root.resolve(strict=True)==root
 mounts=[]
 for line in pathlib.Path('/proc/self/mountinfo').read_text().splitlines():
  before,sep,after=line.partition(' - ');assert sep
  raw=before.split()[4]
  for old,new in (('\\040',' '),('\\011','\t'),('\\012','\n'),('\\134','\\')):raw=raw.replace(old,new)
  mounts.append((pathlib.Path(raw),after.split()[0]))
 enclosing=[m for m in mounts if root.is_relative_to(m[0])]
 assert enclosing
 nearest=max(enclosing,key=lambda m:len(m[0].parts))
 assert nearest==(pathlib.Path('/'),'overlay'),('fixture root is not in the container overlay',nearest)
 assert not [str(m) for m,_ in mounts if m.is_relative_to(root)],'fixture contains a nested mount'
 return mounts
def validate_directories():
 validate_mounts()
 ids=set();dev=os.stat(root).st_dev;inventory={}
 for n in ports:
  node=root/f'node{n}';meta=os.lstat(node)
  assert stat.S_ISDIR(meta.st_mode) and node.resolve(strict=True)==node,(n,'PGDATA is not a real directory')
  assert meta.st_dev==dev and (meta.st_dev,meta.st_ino) not in ids,(n,'PGDATA inode/device overlap')
  ids.add((meta.st_dev,meta.st_ino))
  def failwalk(error):raise error
  # A path can be physically shared with another data directory even when
  # its realpath and mount are local. PostgreSQL may write any regular file
  # in PGDATA on stop/start, so refuse hard links and external symlinks.
  for directory,subdirs,files in os.walk(node,topdown=True,followlinks=False,onerror=failwalk):
   for name in subdirs+files:
    path=pathlib.Path(directory)/name;item=os.lstat(path)
    if stat.S_ISLNK(item.st_mode):within(path,node,True)
    elif stat.S_ISREG(item.st_mode):
     assert item.st_dev==dev and item.st_nlink==1,(n,'PGDATA contains a hard-linked file',str(path))
  wal=within(node/'pg_wal',node,True);assert wal.is_dir()
  wal_stat=wal.stat();assert wal_stat.st_dev==dev
  tablespace=node/'pg_tblspc';assert tablespace.is_dir() and not tablespace.is_symlink()
  targets=[]
  for entry in tablespace.iterdir():
   target=within(entry,node,True);assert entry.is_symlink() and target.is_dir()
   target_stat=target.stat();assert target_stat.st_dev==dev
   targets.append({'path':str(target),'device':target_stat.st_dev,'inode':target_stat.st_ino})
  targets.sort(key=lambda x:x['path'])
  log=node/'server.log'
  assert not log.is_symlink();within(log,node,False)
  inventory[n]={'device':meta.st_dev,'inode':meta.st_ino,
                'wal':{'path':str(wal),'device':wal_stat.st_dev,'inode':wal_stat.st_ino},
                'tablespaces':targets}
 if 'directory_checks' in r:
  assert inventory==r['directory_checks'],'PGDATA/WAL/tablespace identity changed since preflight'
 else:r['directory_checks']=inventory
 save()
def validate_build():
 target=pathlib.Path('/work/pg-install-r428-isolated')
 assert target.is_dir() and not target.is_symlink() and target.resolve(strict=True)==target
 expected={
  'lib/postgresql/pg_raft.so':'/work/pg-raft-src-r426-candidates/pg_raft.so',
  'lib/postgresql/pg_partdist.so':'/work/pg-partdist-src-r426-candidates/pg_partdist.so',
  'share/postgresql/extension/pg_raft--1.0.sql':'/work/pg-raft-src-r426-candidates/sql/pg_raft--1.0.sql',
  'share/postgresql/extension/pg_partdist--1.0.sql':'/work/pg-partdist-src-r426-candidates/sql/pg_partdist--1.0.sql'}
 assert set(staged['files'])==set(expected)
 recorded=build['source_hashes'];actual=set()
 for project in ('pg-raft-src','pg-partdist-src'):
  source=pathlib.Path('/source')/project;copy=pathlib.Path('/work')/(project+'-r426-candidates')
  for path in source.rglob('*'):
   if not path.is_file() or not(path.suffix in ('.c','.h','.sql','.control') or path.name=='Makefile'):continue
   key=project+'/'+str(path.relative_to(source));actual.add(key)
   digest=hashlib.sha256(path.read_bytes()).hexdigest()
   assert key in recorded and digest==recorded[key],('source changed since build',key)
   assert hashlib.sha256((copy/path.relative_to(source)).read_bytes()).hexdigest()==digest,('build copy changed',key)
 assert actual==set(recorded),'build source inventory changed'
 for rel,origin in expected.items():
  meta=staged['files'][rel];path=target/rel
  assert meta['source']==origin and not path.is_symlink() and path.resolve(strict=True).is_relative_to(target)
  assert not os.path.samefile(path,pathlib.Path('/work/pg-install')/rel),(rel,'private artifact shares original inode')
  digest=hashlib.sha256(path.read_bytes()).hexdigest()
  assert digest==meta['sha256']==hashlib.sha256(pathlib.Path(origin).read_bytes()).hexdigest(),rel
 r['build_revalidated']={'source_files':len(actual),'artifacts':len(expected)};save()
def validate_settings(n):
 node=root/f'node{n}'
 names=('config_file','hba_file','ident_file','external_pid_file','log_directory','log_filename','unix_socket_directories',
        'archive_mode','log_destination','ssl','ssl_cert_file','ssl_key_file','ssl_ca_file','ssl_crl_file','ssl_crl_dir')
 values=ready(n,'SELECT '+','.join('current_setting(%s)' for _ in names),names)[0]
 settings=dict(zip(names,values))
 # PostgreSQL may have valid but not-yet-reloaded changes or a pending
 # restart. Compare the effective on-disk settings with the running server
 # for all paths, sockets, libraries and shell commands affected by restart.
 # Return only booleans and names, never command/secret contents, to evidence.
 relevant=['data_directory','config_file','hba_file','ident_file','external_pid_file',
           'unix_socket_directories','unix_socket_group','unix_socket_permissions','port','listen_addresses',
           'log_directory','log_filename','log_destination','logging_collector','archive_mode','archive_command',
           'restore_command','archive_cleanup_command','recovery_end_command','ssl_passphrase_command',
           'ssl_passphrase_command_supports_reload','ssl','ssl_cert_file','ssl_key_file','ssl_ca_file',
           'ssl_crl_file','ssl_crl_dir','dynamic_library_path','shared_preload_libraries']
 assert ready(n,'SELECT count(*) FROM pg_file_settings WHERE error IS NOT NULL')==[(0,)],(n,'configuration file has parse or validation errors')
 current=ready(n,'SELECT name,pending_restart FROM pg_settings WHERE name=ANY(%s) ORDER BY name',(relevant,))
 assert set(name for name,_ in current)==set(relevant),(n,'required settings cannot be inspected')
 assert all(not pending for _,pending in current),(n,'path or startup setting pending restart')
 file_settings=ready(n,"""SELECT f.name,f.applied,
 CASE WHEN s.vartype='bool' THEN
        CASE WHEN lower(f.setting) IN ('on','true','yes','1') THEN s.setting='on'
             WHEN lower(f.setting) IN ('off','false','no','0') THEN s.setting='off' ELSE false END
      WHEN s.vartype='integer' THEN
        CASE WHEN f.setting ~ '^[0-9]+$' AND s.setting ~ '^[0-9]+$'
             THEN f.setting::numeric=s.setting::numeric ELSE false END
      WHEN s.vartype='enum' THEN lower(f.setting)=lower(s.setting)
      ELSE f.setting=s.setting END AS matches_running
 FROM pg_file_settings f JOIN pg_settings s USING(name)
 WHERE f.name=ANY(%s) ORDER BY f.name,f.seqno""",(relevant,))
 seen=set()
 for name,applied,matches in file_settings:
  assert name not in seen and applied and matches,(n,'configuration duplicates or differs from running setting',name)
  seen.add(name)
 config_paths=[within(settings[key],node,True) for key in ('config_file','hba_file','ident_file')]
 if settings['external_pid_file']:within(settings['external_pid_file'],node,False)
 within(settings['log_directory'],node,False)
 if settings['ssl']=='on':
  for key in ('ssl_cert_file','ssl_key_file'):
   assert settings[key];within(settings[key],node,True)
  for key in ('ssl_ca_file','ssl_crl_file','ssl_crl_dir'):
   if settings[key]:within(settings[key],node,True)
 filename=settings['log_filename']
 assert filename and '/' not in filename and filename not in ('.','..'),(n,'unsafe log_filename')
 assert settings['archive_mode']=='off',(n,'archive mode can execute an external command')
 for key in ('archive_command','restore_command','archive_cleanup_command','recovery_end_command','ssl_passphrase_command'):
  safe=ready(n,"SELECT current_setting(%s) IN ('','(disabled)')",(key,))
  assert safe==[(True,)],(n,'external shell command is configured',key)
 assert set(settings['log_destination'].replace(' ','').split(','))<=set(('stderr','csvlog','jsonlog')),(n,'external log destination')
 # Support ordinary unquoted lists; ambiguous quoting/embedded commas are
 # refused rather than interpreting an external socket path incorrectly.
 sockets=settings['unix_socket_directories']
 assert '"' not in sockets and "'" not in sockets,(n,'ambiguous socket directory list')
 if sockets.strip():
  for name in sockets.split(','):
   name=name.strip();assert name and pathlib.Path(name).is_absolute()
   path=pathlib.Path(name).resolve(strict=True)
   if path==pathlib.Path('/tmp'):
    # Only the two known fixture ports may use the shared directory, and
    # each exact socket and lock must be owned by the matching postmaster.
    # Do not accept /tmp generally or touch any other socket (e.g. node48).
    assert n in (47,51) and not pathlib.Path(name).is_symlink()
    tmp=path.stat();assert tmp.st_uid==0 and tmp.st_mode & stat.S_ISVTX
    mounts=validate_mounts();enclosing=[m for m in mounts if path.is_relative_to(m[0])]
    assert max(enclosing,key=lambda m:len(m[0].parts))==(pathlib.Path('/'),'overlay'),(n,'shared socket directory mounted externally')
    state=observed(n);assert state['state']=='running',(n,state)
    sock=path/f'.s.PGSQL.{ports[n]}';lock=path/f'.s.PGSQL.{ports[n]}.lock'
    a=os.lstat(sock);b=os.lstat(lock);owner=node.stat().st_uid
    assert stat.S_ISSOCK(a.st_mode) and stat.S_ISREG(b.st_mode) and not lock.is_symlink()
    assert a.st_uid==owner and b.st_uid==owner and b.st_nlink==1
    lines=lock.read_text().splitlines()
    assert int(lines[0])==state['pid'] and pathlib.Path(lines[1]).resolve(strict=True)==node and int(lines[3])==ports[n]
   else:
    assert path==root/'socket' or path.is_relative_to(node),(n,'socket directory outside authorized node',str(path))
    assert path.is_dir()
 for path, in ready(n,'SELECT DISTINCT sourcefile FROM pg_file_settings WHERE sourcefile IS NOT NULL'):
  config_paths.append(within(path,node,True))
 # pg_file_settings lists loaded files but can omit an empty include_dir or
 # missing include_if_exists. Verify the declared include paths themselves.
 checked=set();declared={}
 def check_includes(path):
  path=within(path,node,True)
  if path in checked:return
  checked.add(path)
  data=path.read_bytes();declared[str(path)]=hashlib.sha256(data).hexdigest()
  for line in data.decode('utf-8').splitlines():
   match=re.match(r'^\s*(include(?:_if_exists|_dir)?)\s*(?:=\s*)?(.*)$',line,re.IGNORECASE)
   if not match:continue
   try:tokens=shlex.split(match.group(2),comments=True,posix=True)
   except ValueError:raise AssertionError((str(path),'ambiguous include directive'))
   assert len(tokens)==1,(str(path),'ambiguous include directive')
   target=within(path.parent/tokens[0],node,False)
   if match.group(1).lower()=='include_dir':
    assert target.is_dir(),(str(path),'missing include directory')
    entries=sorted(target.glob('*.conf'))
    declared[str(target)+'/']=[str(entry) for entry in entries]
    for entry in entries:check_includes(within(entry,node,True))
   elif target.exists():check_includes(target)
   else:
    assert match.group(1).lower()=='include_if_exists',(str(path),'missing required include')
    declared[str(target)]='absent'
 for path in config_paths:check_includes(path)
 # HBA database/user @files are additional configuration inputs. Refuse
 # external lists even when they do not themselves contain an include.
 hba=pathlib.Path(settings['hba_file']).resolve(strict=True)
 for line in hba.read_text().splitlines():
  if '@' not in line:continue
  try:tokens=shlex.split(line,comments=True,posix=True)
  except ValueError:raise AssertionError((str(hba),'ambiguous HBA list path'))
  for token in tokens:
   if token.startswith('@'):
    assert len(token)>1,(str(hba),'empty HBA list path')
    extra=within(hba.parent/token[1:],node,True)
    declared[str(extra)]=hashlib.sha256(extra.read_bytes()).hexdigest()
 baseline=r.setdefault('configuration_hashes',{})
 if n in baseline:assert baseline[n]==declared,(n,'configuration or include files changed since preflight')
 else:baseline[n]=declared
 r.setdefault('settings_checks',{})[n]=settings;save()
def verify_saved_configuration(n):
 # The server is stopped here, so compare the original validated include
 # files and include-dir contents directly before each start.
 node=root/f'node{n}'
 for name,expected in r['configuration_hashes'][n].items():
  if name.endswith('/'):
   directory=within(name[:-1],node,True)
   assert sorted(str(x) for x in directory.glob('*.conf'))==expected,(n,'include directory changed before start',name)
  elif expected=='absent':
   assert not os.path.lexists(name),(n,'previously absent include appeared before start',name)
  else:
   path=within(name,node,True)
   assert hashlib.sha256(path.read_bytes()).hexdigest()==expected,(n,'configuration changed before start',name)

def observed(n):
 """Never infer stop/start from pg_ctl's reply alone."""
 pidfile=root/f'node{n}/postmaster.pid'
 try:pidmeta=os.lstat(pidfile)
 except FileNotFoundError:pidmeta=None
 except OSError as e:return {'state':'unknown','reason':repr(e)}
 if pidmeta is None:
  # Startup may be between spawning postgres and writing postmaster.pid.
  # Do not issue a second start in that indeterminate window.
  for proc in pathlib.Path('/proc').iterdir():
   if not proc.name.isdigit():continue
   try:args=(proc/'cmdline').read_bytes().split(b'\0')
   except (OSError,ProcessLookupError):continue
   if str(root/f'node{n}').encode() in args and any(x in (pg.encode()+b'/postgres',oldpg.encode()+b'/postgres') for x in args):
    return {'state':'unknown','pid':int(proc.name),'reason':'postgres present without postmaster.pid'}
  return {'state':'stopped'}
 try:
  assert stat.S_ISREG(pidmeta.st_mode) and not pidfile.is_symlink()
  lines=pidfile.read_text().splitlines();pid=int(lines[0])
  assert pathlib.Path(lines[1]).resolve(strict=True)==root/f'node{n}' and int(lines[3])==ports[n]
  raw=(pathlib.Path('/proc')/str(pid)/'cmdline').read_bytes()
  args=[x.decode() for x in raw.split(b'\0') if x]
  proc=subprocess.run(['runuser','-u','postgres','--','readlink','-f',f'/proc/{pid}/exe'],capture_output=True,text=True,timeout=20)
  assert proc.returncode==0,(pid,proc.stderr[-300:])
  exe=proc.stdout.strip()
 except (OSError,ValueError,IndexError,UnicodeDecodeError,AssertionError,subprocess.TimeoutExpired) as e:
  return {'state':'unknown','reason':repr(e)}
 expected=str(root/f'node{n}')
 if len(args)<3 or args[0] not in (pg+'/postgres',oldpg+'/postgres') or exe!=args[0] or expected not in args:
  return {'state':'unknown','pid':pid,'args':args[:4]}
 return {'state':'running','pid':pid,'executable':exe}
def maps(n,private):
 state=observed(n);assert state['state']=='running',(n,state)
 p=subprocess.run(['runuser','-u','postgres','--','cat',f'/proc/{state["pid"]}/maps'],capture_output=True,text=True,timeout=20)
 assert p.returncode==0,(n,'cannot inspect actual mapped extension libraries',p.stderr[-500:])
 base='/work/pg-install-r428-isolated' if private else '/work/pg-install'
 expected=[f'{base}/lib/postgresql/{lib}.so' for lib in ('pg_raft','pg_partdist')]
 paths=sorted({line.split()[-1] for line in p.stdout.splitlines() if line.split() and line.split()[-1].endswith(('/pg_raft.so','/pg_partdist.so'))})
 assert sorted(expected)==paths,(n,'unexpected mapped libraries',paths)
 r['runtime_maps'][str(n)+(' private' if private else ' old')]=paths;save()
def ctl(n,action,private=True):
 c=connections.pop(n,None)
 if c:c.close()
 pgdir=pg if private else oldpg
 validate_mounts()
 node=root/f'node{n}';metadata=os.lstat(node);expected=r['directory_checks'][n]
 assert stat.S_ISDIR(metadata.st_mode) and node.resolve(strict=True)==node
 assert (metadata.st_dev,metadata.st_ino)==(expected['device'],expected['inode']),(n,'PGDATA inode changed')
 state=observed(n)
 if action=='stop':
  assert state['state']=='running' and state['executable']==pgdir+'/postgres',(n,state)
 else:
  assert state['state']=='stopped' and n not in r['uncertain_starts'],(n,state,'unsafe repeat start')
  verify_saved_configuration(n)
  log=node/'server.log';assert not log.is_symlink();within(log,node,False)
  sockets=r['settings_checks'][n]['unix_socket_directories']
  if any(pathlib.Path(x.strip()).resolve(strict=False)==pathlib.Path('/tmp') for x in sockets.split(',') if x.strip()):
   for suffix in ('','.lock'):
    endpoint=pathlib.Path('/tmp')/f'.s.PGSQL.{ports[n]}{suffix}'
    assert not os.path.lexists(endpoint),(n,'original socket or lock remains; start result unknown',str(endpoint))
 command=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pgdir+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','90']
 command+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/f'node{n}/server.log'),'start']
 x={'node':n,'action':action,'command':command,'at':time.time()};r['commands'].append(x);save()
 output=''
 try:
  p=subprocess.run(command,capture_output=True,text=True,timeout=120)
  output=p.stdout+p.stderr;x['code']=p.returncode
 except subprocess.TimeoutExpired as error:
  output=str(error);x['error']=repr(error)
 except OSError as error:
  output=str(error);x['error']=repr(error)
 finally:
  x['observed']=observed(n);x['seconds']=time.time()-x['at']
  expected_state='stopped' if action=='stop' else 'running'
  if (x.get('code')!=0 or x['observed']['state']!=expected_state or
      (action=='start' and x['observed'].get('executable')!=pgdir+'/postgres')):
   uncertain=r['uncertain_starts' if action=='start' else 'uncertain_stops']
   if n not in uncertain:uncertain.append(n)
  (out/(str(len(r['commands']))+'-'+action+'-'+str(n)+'.log')).write_text(output)
  save()
 expected='stopped' if action=='stop' else 'running'
 assert x.get('code')==0 and x['observed']['state']==expected,(n,action,x)
 if action=='start':assert x['observed']['executable']==pgdir+'/postgres',(n,x)
def prefix(n,g):
 return read_prefix(root/f'node{n}',g,n,prior['source_seal']['cluster_uuid'])
def install_sql(n,definitions):
 # A failed or lost reply is deliberately reissued with the same idempotent
 # CREATE OR REPLACE statements, never with another extension version.
 for label,definition in definitions:
  step=r['sql_install'].setdefault(str(n),{}).setdefault(label,{'attempts':0})
  if step.get('state')=='confirmed':continue
  step['attempts']+=1;step['state']='unknown';save()
  ready(n,'BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+definition+'\nCOMMIT;')
  step['state']='confirmed';save()
def verify_sql(n):
 assert ready(n,"SELECT p.prosrc FROM pg_proc p JOIN pg_namespace s ON s.oid=p.pronamespace WHERE s.nspname='partdist' AND p.oid=to_regprocedure('partdist.pg_raft_group_committed_prepare_candidates(bigint,bigint,bigint)')")==[('pg_raft_group_committed_prepare_candidates',)]
 assert ready(n,"SELECT position('FROM partdist.pg_raft_group_committed_prepare_candidates(' IN "
                "pg_get_functiondef(to_regprocedure('partdist.prepared_branch_decision(oid,bigint,bigint)')))>0")==[(True,)]
 try:sql(n,'SELECT count(*) FROM partdist.pg_raft_group_committed_prepare_candidates(0,0,0)')
 except psycopg2.Error as e:assert e.pgcode=='22023',e.pgcode
 else:raise AssertionError('candidate C symbol validation unexpectedly accepted invalid group')
try:
 # Output must itself remain inside the same authorized fixture.
 assert root.resolve(strict=True)==root and not (root/'evidence').is_symlink()
 assert (root/'evidence').resolve(strict=True)==root/'evidence'
 validate_mounts()
 out.mkdir(exist_ok=False)
 output_created=True
 save()
 validate_directories()
 # Record the existing shared files; this script never replaces them.
 old_tree=pathlib.Path('/work/pg-install')
 shared_files=['lib/postgresql/pg_raft.so','lib/postgresql/pg_partdist.so',
               'share/postgresql/extension/pg_raft--1.0.sql',
               'share/postgresql/extension/pg_partdist--1.0.sql']
 r['old_shared_sha256']={rel:hashlib.sha256((old_tree/rel).read_bytes()).hexdigest() for rel in shared_files}
 # Use exactly the SQL that was included in the validated build snapshot.
 definitions=[];r['sql_sha256']={}
 for project,rel in (('pg-raft-src','sql/committed_data.sql'),('pg-partdist-src','sql/replayed_verdict.sql')):
  key=project+'/'+rel;copy=pathlib.Path('/work')/(project+'-r426-candidates')/rel
  data=copy.read_bytes();digest=hashlib.sha256(data).hexdigest()
  assert digest==build['source_hashes'][key],key
  assert hashlib.sha256((pathlib.Path('/source')/key).read_bytes()).hexdigest()==digest,key
  definitions.append((key,data.decode('utf-8')));r['sql_sha256'][key]=digest
 save()
 # Recheck all build inputs and both installed artifacts, not just SQL.
 validate_build()
 for n in ports:
  state=observed(n);assert state['state']=='running' and state['executable']==oldpg+'/postgres',(n,state)
  assert ready(n,"SELECT current_setting('pg_raft.node_id')::integer,current_setting('data_directory'),current_setting('port')::integer")==[(n,str(root/f'node{n}'),ports[n])]
  validate_settings(n)
  maps(n,False)
  # Do not terminate another ongoing client operation or open transaction.
  # Internal background workers and genuinely idle client sessions are not
  # evidence of a business transaction. No SQL text or credentials logged.
  wait_for_no_busy(n)
  assert ready(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")==[(0,0,0,'on')]
  inv=r['inventory'][n]={};inv['shards']=ready(n,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')
  if n==51:
   inv['seal']=ready(n,'SELECT partdist.pg_raft_node_retirement_status()')[0][0];assert inv['seal']==prior['source_seal']
  else:
   inv['identity']=ready(n,'SELECT partdist.pg_raft_node_identity_status()')[0][0];assert inv['identity']['state']=='active' and inv['identity']['node_id']==n
   groups=(0,102012,102013) if n in (3,47) else (0,)
   inv['memberships']={g:ready(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for g in groups}
   assert inv['memberships'][0]['committed_voters']==[1,2,3,47]
   if n in (3,47):
    for g in (102012,102013):assert inv['memberships'][g]['phase']=='stable' and inv['memberships'][g]['committed_voters']==[3,47]
  save()
 for n in (3,47):assert ready(n,'SELECT * FROM partdist.dtx_peek(102012,155652)')==[(1,4400024)]
 r['prefix_before']={f'{n}:{g}':prefix(n,g) for n in (1,2,3,47) for g in ((0,102012,102013) if n in (3,47) else (0,))}
 assert all(not p['unresolved_ingress'] for p in r['prefix_before'].values()),'unresolved physical ingress before restart'
 save()
 for n in (47,51,3,2,1):
  validate_directories();validate_settings(n)
  state=observed(n);assert state['state']=='running' and state['executable']==oldpg+'/postgres',(n,state)
  assert ready(n,"SELECT current_setting('pg_raft.node_id')::integer,current_setting('data_directory'),current_setting('port')::integer")==[(n,str(root/f'node{n}'),ports[n])]
  wait_for_no_busy(n)
  r['attempted_stops'].append(n);save();ctl(n,'stop',private=False)
 assert all(observed(n)['state']=='stopped' for n in ports)
 validate_build()
 private_transition=True;r['private_transition']=True;save()
 for n in (1,2,3,47,51):
  ctl(n,'start')
  pid=int((root/f'node{n}/postmaster.pid').read_text().splitlines()[0]);args=(pathlib.Path('/proc')/str(pid)/'cmdline').read_bytes().split(b'\0')
  assert args[0]==b'/work/pg-install-r428-isolated/bin/postgres' and str(root/f'node{n}').encode() in args,(n,pid,args[:4])
  maps(n,True)
  # Function DDL is limited to the exact hashed modules and this database.
  install_sql(n,definitions)
  verify_sql(n)
 deadline=time.monotonic()+1200
 while True:
  all_ready=True;after={}
  for n in (1,2,3,47):
   groups=(0,102012,102013) if n in (3,47) else (0,)
   for g in groups:
    m=ready(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0];before=r['inventory'][n]['memberships'][g]
    assert m and all(m[k]==before[k] for k in fields),(n,g,m,before)
    assert m['current_term']>=before['current_term']
    assert m['configuration_snapshot_index']>=before['configuration_snapshot_index']
    if m['configuration_snapshot_index']==before['configuration_snapshot_index']:
     assert m['configuration_snapshot_term']==before['configuration_snapshot_term']
    after[f'{n}:{g}']=m
    all_ready=all_ready and m['last_applied']==m['journal_commit_index'] and m['role'] in ('leader','follower')
  r['memberships_after']=after;save()
  for g in (0,102012,102013):all_ready=all_ready and sum(m['role']=='leader' for k,m in after.items() if k.endswith(':'+str(g)))==1
  if all_ready:break
  assert time.monotonic()<deadline,'original groups have not recovered';time.sleep(5)
 for n in ports:
  inv=r['inventory'][n];assert ready(n,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')==inv['shards']
  assert ready(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")==[(0,0,0,'on')]
  if n==51:assert ready(n,'SELECT partdist.pg_raft_node_retirement_status()')[0][0]==inv['seal']
  else:
   identity=ready(n,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
   assert identity==inv['identity']
 for key,before in r['prefix_before'].items():
  n,g=map(int,key.split(':'));after=prefix(n,g)
  assert after['header_sha256']==before['header_sha256'] and after['commit']>=before['commit']
  assert all(after['entries'].get(k)==v for k,v in before['entries'].items()),key
  old_checkpoint=before['configuration_checkpoint'];new_checkpoint=after['configuration_checkpoint']
  if old_checkpoint is not None:
   assert new_checkpoint is not None and new_checkpoint['index']>=old_checkpoint['index'],key
   if new_checkpoint['index']==old_checkpoint['index']:assert new_checkpoint==old_checkpoint,key
  assert not after['unresolved_ingress'],key
 for n in (3,47):assert ready(n,'SELECT * FROM partdist.dtx_peek(102012,155652)')==[(1,4400024)]
 assert r['old_shared_sha256']=={rel:hashlib.sha256((old_tree/rel).read_bytes()).hexdigest() for rel in shared_files}
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e)
 if output_created:save()
 raise
finally:
 for c in connections.values():c.close()
 connections.clear()
 # Reconcile actual PGDATA/process state even when pg_ctl returned an error
 # or timed out: its side effect may have completed before the lost reply.
 # Before any private start only the original binary is allowed. After that
 # boundary recover all five with the compatible private binary and finish
 # each node's original ordered SQL stage, including unknown-outcome retries.
 if r.get('error') and r['attempted_stops']:
  for n in (1,2,3,47,51):
   if not private_transition and n not in r['attempted_stops']:continue
   item={'node':n,'private':private_transition,'before':observed(n)};r['restores'].append(item);save()
   try:
    state=item['before'];assert state['state'] in ('running','stopped'),(n,state)
    expected=(pg if private_transition else oldpg)+'/postgres'
    if state['state']=='stopped':
     assert n not in r['uncertain_stops'],(n,'prior stop result unknown; automatic restart refused')
     assert n not in r['uncertain_starts'],(n,'prior start result unknown; automatic second start refused')
     ctl(n,'start',private=private_transition)
    else:
     assert n not in r['uncertain_stops'],(n,'stop result unknown; running process may still be shutting down')
     assert state['executable']==expected,(n,state,expected)
    maps(n,private_transition)
    assert ready(n,"SELECT current_setting('pg_raft.node_id')::integer,current_setting('data_directory')")==[(n,str(root/f'node{n}'))]
    if private_transition:
     install_sql(n,definitions);verify_sql(n)
    item['state']='running_and_sql_reconciled' if private_transition else 'original_runtime_restored'
   except BaseException as e:item['state']='unresolved';item['error']=repr(e)
   finally:item['after']=observed(n);save()
  try:
   r['old_shared_unchanged_after_error']=r['old_shared_sha256']=={rel:hashlib.sha256((old_tree/rel).read_bytes()).hexdigest() for rel in shared_files}
  except BaseException as e:r['old_shared_check_error']=repr(e)
  save()
 for c in connections.values():c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
