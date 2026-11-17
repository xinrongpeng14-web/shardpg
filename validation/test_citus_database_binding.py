"""Actual Citus task classification on offline copies of the owned control fixture.

The source five-node PGDATA/runtime stay stopped and unchanged. Copies retain
original identities exclusively for this component upgrade test; this does not
validate clone impersonation, initial data admission or business migration.
"""
import argparse
import ctypes
import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import shutil
import socket
import subprocess
import time
import traceback
import psycopg2

parser=argparse.ArgumentParser()
parser.add_argument('--run',required=True)
parser.add_argument('--build',default='driver-replay-r29')
parser.add_argument('--empty-recovery',action='store_true')
args=parser.parse_args()
assert re.fullmatch(r'citus-database-r[0-9]+',args.run)
assert re.fullmatch(r'driver-replay-r[0-9]+',args.build)
assert socket.gethostname()=='118ac2a4668c'
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert ctypes.CDLL(None).prctl(36,1,0,0,0)==0
base=Path('/work/scale-e2e-v8/normal-current-afa936b')
prefix=base/'driver-kernel-r5/install'
accepted=json.loads((base/args.build/'result.json').read_text());assert accepted['passed']
for path,digest in accepted['artifacts'].items(): assert hashlib.sha256(Path(path).read_bytes()).hexdigest()==digest,path
source={n:(base/f'cluster/control-bootstrap-r2/node{n}' if n<4 else base/f'admission/node{n}') for n in [1,2,3,79,80]}
ports={1:19371,2:19372,3:19373,79:19379,80:19380}
requests=json.loads((base/'managed-database-onboarding/requests.json').read_text())['requests']
requests['80']=json.loads((base/'managed-database-onboarding/node80-request.json').read_text())['request']
passfile=base/'admission/pgpass';assert passfile.is_file()
root=base/args.run;assert not root.exists()

def processes():
 found={'postgres':[],'zombies':[]}
 for p in Path('/proc').glob('[0-9]*/status'):
  try: text=p.read_text();name=(p.parent/'comm').read_text().strip()
  except FileNotFoundError: continue
  if name=='postgres': found['postgres'].append(int(p.parent.name))
  if 'State:\tZ' in text: found['zombies'].append(int(p.parent.name))
 return found
assert not any(processes().values()),processes()
for p in source.values():
 assert p.is_dir() and not (p/'postmaster.pid').exists(),p
 assert not any(x.is_symlink() for x in p.rglob('*')),p
root.mkdir();account=pwd.getpwnam('postgres')
os.chown(root,account.pw_uid,account.pw_gid)
(root/'socket').mkdir();os.chown(root/'socket',account.pw_uid,account.pw_gid)
result={'passed':False,'scope':'Actual committed DB_BIND/RLI Citus classification, real task authorization refusal and partial-witness recovery on new offline-copy fixtures. No native creation authorization, data-group admission, clone security, business migration or power-loss acceptance.','commands':[],'queries':[],'checks':{}}
started=set();connections={};fault=None;extra_directory=None

def save(): (root/'result.json').write_text(json.dumps(result,indent=2,default=str))
def source_hashes():
 return {str(p):hashlib.sha256(p.read_bytes()).hexdigest() for data in source.values() for p in data.rglob('*') if p.is_file()}
original_hashes=source_hashes();result['source_files_sha256']=original_hashes;save()
data={n:root/f'node{n}' for n in source}

def command(argv,label,check=True):
 argv=list(map(str,argv));r=subprocess.run(['runuser','-u','postgres','--']+argv,capture_output=True,text=True,timeout=45,
  env=dict(os.environ,PGPASSFILE=str(passfile)))
 (root/(label+'.stdout')).write_text(r.stdout);(root/(label+'.stderr')).write_text(r.stderr)
 result['commands'].append({'label':label,'argv':argv,'returncode':r.returncode});save()
 if check: assert r.returncode==0,(label,r.stderr[-1500:])
 return r

def start(node,label):
 logfile=root/(label+'.log');logfile.touch();os.chown(logfile,account.pw_uid,account.pw_gid)
 # Explicit command-line locations outrank any copied config/auto.conf path.
 options=' '.join(['-c data_directory='+str(data[node]),'-c port='+str(ports[node]),'-c listen_addresses=127.0.0.1',
  '-c shared_preload_libraries=citus,pg_partdist,pg_raft','-c dynamic_library_path='+str(prefix/'lib/postgresql'),
  '-c unix_socket_directories='+str(root/'socket'),'-c external_pid_file='+str(root/f'node{node}.pid'),'-c logging_collector=off'])
 started.add(node)
 command([prefix/'bin/pg_ctl','-D',data[node],'-l',logfile,'-o',options,'-w','-t','30','start'],label)
 c=psycopg2.connect(host='127.0.0.1',port=ports[node],user='postgres',dbname='postgres',passfile=str(passfile),connect_timeout=5,
  options='-c statement_timeout=30000',application_name='native-citus-database-classification')
 c.autocommit=True;connections[node]=c
 assert query(node,'SHOW data_directory')==[(str(data[node]),)]
 assert query(node,'SHOW shardpg.first_shard_coordinator')==[('on',)]
 query(node,'SET citus.override_table_visibility=off')

def stop(node,label):
 if node in connections: connections.pop(node).close()
 r=command([prefix/'bin/pg_ctl','-D',data[node],'-w','-t','25','-m','fast','stop'],label,False)
 if r.returncode:
  command([prefix/'bin/pg_ctl','-D',data[node],'-w','-t','15','-m','immediate','stop'],label+'-immediate')
 started.discard(node)

def query(node,statement,parameters=None,reject=None):
 item={'node':node,'sql':statement,'parameters':parameters};result['queries'].append(item)
 try:
  with connections[node].cursor() as cur:
   cur.execute(statement,parameters);rows=cur.fetchall() if cur.description else None
   item['rows']=rows;save();assert reject is None,('expected refusal',reject)
   return rows
 except psycopg2.Error as error:
  item['error']={'sqlstate':error.pgcode,'message':error.diag.message_primary,'detail':error.diag.message_detail,'hint':error.diag.message_hint};save()
  if reject: assert error.pgcode==reject,(node,reject,error.pgcode,str(error));return item['error']
  raise

def classify(node,label):
 proof=query(node,'SELECT partdist.pg_raft_database_binding(%s::uuid)',(requests[str(node)],))[0][0]
 observation=query(node,'SELECT partdist.pg_raft_citus_database_state(5::oid)')[0][0]
 assert observation=={'state':1,'binding':proof,'classification_only':True,'creation_authorized':False},observation
 cap=query(node,'SELECT partdist.worker_create_capabilities()')[0][0]
 assert cap['citus_database_state_provider_present'] and not cap['current_authorization_proven']
 assert not cap['citus_task_provider_present']
 result['checks'][label]={'binding':proof,'classification':observation,'task_provider_present':False};save()
 for oid in [0,1,999999]:
  assert query(node,'SELECT partdist.pg_raft_citus_database_state(%s::oid)',(oid,))[0][0]['state']==-1
 return proof

def wait_ready(node,expected,label):
 deadline=time.monotonic()+60
 while True:
  ready=query(node,'SELECT partdist.node_recovery_ready(),partdist.demux_is_ready()')[0]
  if ready==(expected,expected):
   result['checks'][label]={'node_ready':ready[0],'demux_ready':ready[1]};save();return
  assert time.monotonic()<deadline,(node,expected,ready)
  time.sleep(.2)

def elected(label):
 deadline=time.monotonic()+60
 while True:
  states={n:query(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in sorted(started)}
  leaders=[n for n,s in states.items() if s and s['role']=='leader']
  if len(leaders)==1 and all(s and s['phase']=='stable' and s['committed_voters']==[1,2,3,79,80] for s in states.values()):
   leader=leaders[0]
   if query(leader,'SELECT partdist.pg_raft_group_read_barrier(0,%s)',(states[leader]['current_term'],))[0][0]>0:
    result['checks'][label]=states;save();return leader
  assert time.monotonic()<deadline,states
  time.sleep(.2)

def fsync_directory(path):
 fd=os.open(path,os.O_RDONLY|os.O_DIRECTORY)
 try:os.fsync(fd)
 finally:os.close(fd)

try:
 for n,original in source.items():
  shutil.copytree(original,data[n])
  for p in [data[n],*data[n].rglob('*')]:os.chown(p,account.pw_uid,account.pw_gid)
 for n in data:start(n,'initial-'+str(n))
 install="""CREATE OR REPLACE FUNCTION partdist.pg_raft_citus_database_state(oid)
 RETURNS jsonb AS '$libdir/pg_raft','pg_raft_citus_database_state' LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
 REVOKE ALL ON FUNCTION partdist.pg_raft_citus_database_state(oid) FROM PUBLIC"""
 if args.empty_recovery:
  install+=';'+Path('/source/pg-partdist-src/sql/node_recovery.sql').read_text()
 for n in data:
  query(n,'BEGIN');query(n,'SET LOCAL citus.enable_ddl_propagation=off');query(n,install);query(n,'COMMIT')
  classify(n,'initial-'+str(n))
 elected('initial-fresh-five-voter-barrier')
 if args.empty_recovery:
  for n in data:wait_ready(n,True,'initial-native-empty-ready-'+str(n))
 rli_before={n:{p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in data[n].glob('pg_raft_local_incarnation.*')} for n in data}
 table='native_citus_'+args.run.replace('-','_')
 # This local empty logical table is fixture setup only. Actual Citus task
 # construction below runs with ordinary VACU and DDL propagation enabled.
 query(1,'BEGIN');query(1,'SET LOCAL citus.enable_ddl_propagation=off')
 query(1,'CREATE TABLE public.'+table+'(k bigint PRIMARY KEY,v text)');query(1,'COMMIT')
 query(1,'SET citus.shard_count=1')
 failure=query(1,"SELECT create_distributed_table(%s,'k',colocate_with=>'none')",('public.'+table,),reject='55000')
 assert failure['message']=='Citus shard creation lacks a verified control authorization',failure
 assert query(1,'SELECT count(*) FROM pg_dist_partition WHERE logicalrelid=%s::regclass',('public.'+table,))==[(0,)]
 for n in data:
  # Literal numeric Citus suffix, not LIKE wildcards or the logical table's
  # primary-key index. Preserve the actual names/kinds as direct evidence.
  physical=query(n,'SELECT c.relname,c.relkind FROM pg_class c JOIN pg_namespace s ON s.oid=c.relnamespace WHERE s.nspname=%s AND c.relname ~ %s',
   ('public','^'+re.escape(table)+'_[0-9]+$'))
  assert physical==[],physical
  assert query(n,'SELECT count(*) FROM pg_prepared_xacts')==[(0,)]
  assert query(n,'SELECT partdist.dtx_pending_count()')==[(0,)]
  assert all(g[0]==0 for g in query(n,'SELECT group_id FROM partdist.pg_raft_group_status()'))
  assert {p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in data[n].glob('pg_raft_local_incarnation.*')}==rli_before[n]
 result['checks']['actual-citus-task-path']={'error':failure,'partial_placement_created':False,'data_group_created':False}
 # Inject partial history loss only into node80's NEW copied directory.
 stop(80,'before-partial-witness-loss')
 original=data[80]/'pg_raft_local_incarnation.witness';backup=root/'node80-original.witness'
 os.rename(original,backup);fsync_directory(original.parent);fsync_directory(root);fault=(original,backup)
 start(80,'missing-witness')
 assert query(80,'SELECT partdist.pg_raft_citus_database_state(5::oid)')[0][0]['state']==-1
 if args.empty_recovery:wait_ready(80,False,'missing-witness-not-ready')
 assert not original.exists(),'runtime recreated missing witness'
 stop(80,'stop-missing-witness')
 os.rename(backup,original);fsync_directory(original.parent);fsync_directory(root);fault=None
 start(80,'restored-original-witness');classify(80,'exact-witness-restored')
 if args.empty_recovery:wait_ready(80,True,'restored-witness-native-ready')
 elected('after-exact-witness-restoration')
 result['checks']['partial-history-loss-is-unknown-not-disabled']=True
 for n in reversed(data):stop(n,'before-normal-restart-'+str(n))
 for n in data:start(n,'normal-restart-'+str(n))
 elected('after-normal-restart')
 for n in data:classify(n,'restart-'+str(n))
 if args.empty_recovery:
  for n in data:wait_ready(n,True,'restart-native-empty-ready-'+str(n))
  stop(80,'before-unexpected-shard-directory')
  extra_directory=data[80]/'pg_parwal/99887766';assert not extra_directory.exists()
  extra_directory.mkdir();os.chown(extra_directory,account.pw_uid,account.pw_gid)
  start(80,'unexpected-shard-directory')
  deadline=time.monotonic()+30
  while 'never-used node has unexpected ParWAL entry 99887766' not in (root/'unexpected-shard-directory.log').read_text():
   assert time.monotonic()<deadline,'native recovery did not diagnose the unexpected directory'
   time.sleep(.2)
  wait_ready(80,False,'unexpected-directory-not-ready')
  stop(80,'stop-unexpected-directory')
  extra_directory.rmdir();extra_directory=None
  start(80,'after-fault-directory-restoration');wait_ready(80,True,'fault-directory-restored-ready')
  # A process can stop midway through the fixed progress scratch write.
  # This is not a replica or decision: native history must prove zero again.
  stop(80,'before-partial-progress-scratch')
  progress=data[80]/'pg_parwal/.demux_progress'
  scratch=progress.with_name('.demux_progress.tmp');assert not scratch.exists()
  with scratch.open('wb') as stream:
   stream.write(progress.read_bytes()[:7]);stream.flush();os.fsync(stream.fileno())
  os.chown(scratch,account.pw_uid,account.pw_gid);fsync_directory(scratch.parent)
  start(80,'partial-progress-scratch');wait_ready(80,True,'partial-progress-scratch-recovered')
  assert not scratch.exists() and progress.stat().st_size==16
  result['checks']['partial-progress-scratch-replaced-after-native-proof']=True;save()
 result['passed']=True
except BaseException:
 result['error']=traceback.format_exc();raise
finally:
 for n in sorted(started,reverse=True):
  try:stop(n,'cleanup-'+str(n))
  except BaseException as error:result.setdefault('cleanup_errors',[]).append(repr(error))
 if fault:
  original,backup=fault
  if not (original.parent/'postmaster.pid').exists() and not original.exists():
   os.rename(backup,original);fsync_directory(original.parent);fsync_directory(root)
 if extra_directory and not (extra_directory.parent.parent/'postmaster.pid').exists():extra_directory.rmdir()
 for _ in range(100):
  while True:
   try:
    pid,_=os.waitpid(-1,os.WNOHANG)
    if not pid:break
   except ChildProcessError:break
  if not any(processes().values()):break
  time.sleep(.05)
 result['cleanup']=processes();result['source_unchanged']=source_hashes()==original_hashes
 result['source_sha256']={name:hashlib.sha256(Path('/source',name).read_bytes()).hexdigest() for name in ['pg-raft-src/src/raft_consensus.c','pg-raft-src/sql/managed_database.sql','pg-raft-src/sql/pg_raft--1.0.sql','validation/test_citus_database_binding.py']}
 save();assert result['source_unchanged'];assert not any(result['cleanup'].values()),result['cleanup']
print(json.dumps({'passed':result['passed'],'queries':len(result['queries']),'result':str(root/'result.json')}))
