"""Actual two-node Citus PREPARE resource lifecycle, not VACU acceptance.

Only a new owned fixture in the designated disposable container is allowed.
No production provider is replaced, no Raft capability or metadata is forged.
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
from psycopg2 import sql as psql

parser = argparse.ArgumentParser()
parser.add_argument('--run', required=True)
parser.add_argument('--kernel-build', default='driver-kernel-r5')
parser.add_argument('--citus-build', default='driver-citus-r4')
args = parser.parse_args()
assert re.fullmatch(r'driver-citus-cleanup-r[0-9]+', args.run)
assert re.fullmatch(r'driver-kernel-r[0-9]+', args.kernel_build)
assert re.fullmatch(r'driver-citus-r[0-9]+', args.citus_build)
assert socket.gethostname() == '118ac2a4668c'
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert ctypes.CDLL(None).prctl(36,1,0,0,0) == 0
base=Path('/work/scale-e2e-v8/normal-current-afa936b')
prefix=base/args.kernel_build/'install'
citus=base/args.citus_build
assert json.loads((citus/'status.json').read_text())['stage']=='complete'
manifest=json.loads((citus/'manifest.json').read_text())
library=Path(manifest['citus_library'])
assert hashlib.sha256(library.read_bytes()).hexdigest()==manifest['sha256']
staged_prefix=Path(manifest['pg_config']).parent.parent
headers=citus/'stage'/str(staged_prefix/'include/postgresql/server').lstrip('/')
root=base/args.run
assert not root.exists()

def processes():
 out={'postgres':[],'zombies':[]}
 for p in Path('/proc').glob('[0-9]*/status'):
  try:
   text=p.read_text();comm=(p.parent/'comm').read_text().strip()
  except FileNotFoundError: continue
  if comm=='postgres': out['postgres'].append(int(p.parent.name))
  if 'State:\tZ' in text: out['zombies'].append(int(p.parent.name))
 return out
assert not any(processes().values()),processes()
root.mkdir()
result={'passed':False,'scope':'Real Citus execution connections and native local/remote PREPARE cleanup only. Test-only private authorization fixture; no VACU manifest, quorum, data admission, migration or power-loss acceptance.','commands':[],'queries':[],'cycles':[]}
started=[];connections=[]
def save(): (root/'result.json').write_text(json.dumps(result,indent=2,default=str))
def run(command,name,user=False,check=True):
 command=list(map(str,command))
 if user: command=['runuser','-u','postgres','--']+command
 r=subprocess.run(command,capture_output=True,text=True,timeout=90)
 (root/(name+'.stdout')).write_text(r.stdout);(root/(name+'.stderr')).write_text(r.stderr)
 result['commands'].append({'name':name,'argv':command,'returncode':r.returncode});save()
 if check: assert r.returncode==0,(name,r.stderr[-3000:])
 return r

def query(conn,statement,parameters=None,reject=None):
 item={'node':conn.info.port,'sql':statement.as_string(conn) if hasattr(statement,'as_string') else statement,'parameters':parameters}
 result['queries'].append(item)
 try:
  with conn.cursor() as cur:
   cur.execute(statement,parameters)
   rows=cur.fetchall() if cur.description else None
   item['rows']=rows;save();assert reject is None,('expected rejection',reject)
   return rows
 except psycopg2.Error as e:
  item['error']=str(e);item['sqlstate']=e.pgcode;save()
  if reject: assert e.pgcode==reject,(reject,e.pgcode,str(e));return
  raise

def connect(port):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',connect_timeout=5,options='-c statement_timeout=15000')
 c.autocommit=True;connections.append(c);return c

def finish(conn,gid,commit):
 query(conn,psql.SQL(('COMMIT' if commit else 'ROLLBACK')+' PREPARED {}').format(psql.Literal(gid)))

try:
 for f in library.parent.glob('citus*.so'): shutil.copy2(f,prefix/'lib/postgresql'/f.name)
 share=citus/'stage'/str(staged_prefix/'share/postgresql/extension').lstrip('/')
 for f in share.glob('citus*'):
  if f.is_file(): shutil.copy2(f,prefix/'share/postgresql/extension'/f.name)
 helper=root/'cleanup_observer.so'
 run(['cc','-Wall','-Werror=implicit-function-declaration','-fPIC','-shared','-I'+str(headers),'-I'+str(prefix/'include/postgresql/server'),'-I'+str(prefix/'include'),'/source/pg-partdist-src/test/citus_driver_cleanup_observer.c','-o',helper],'build-helper')
 account=pwd.getpwnam('postgres')
 for port in [19426,19427]:
  data=root/str(port);data.mkdir();os.chown(data,account.pw_uid,account.pw_gid)
  log=root/(str(port)+'.log');log.touch();os.chown(log,account.pw_uid,account.pw_gid)
  run([prefix/'bin/initdb','-D',data,'-A','trust','--locale=C','--no-instructions'],'initdb-'+str(port),user=True)
  with (data/'postgresql.conf').open('a') as f:
   f.write("\nport=%d\nlisten_addresses='127.0.0.1'\nshared_preload_libraries='citus'\nfsync=on\nmax_prepared_transactions=64\n"%port)
  run([prefix/'bin/pg_ctl','-D',data,'-l',log,'-w','-t','30','start'],'start-'+str(port),user=True);started.append(data)
  c=connect(port);query(c,'CREATE EXTENSION citus')
 master,worker=connections[:2]
 query(master,"SELECT citus_set_coordinator_host('127.0.0.1',19426)")
 query(master,"SELECT citus_add_node('127.0.0.1',19427)")
 query(master,"SET citus.shard_count=2")
 query(master,'CREATE TABLE cleanup_dist(id integer PRIMARY KEY,value integer)')
 query(master,"SELECT create_distributed_table('cleanup_dist','id')")
 query(master,'CREATE TABLE cleanup_local(id integer PRIMARY KEY,value integer)')
 query(master,"CREATE FUNCTION public.park_original(boolean,text) RETURNS jsonb LANGUAGE C STRICT AS '%s','test_citus_park_original'"%helper)
 query(master,"CREATE FUNCTION public.lifecycle_state() RETURNS jsonb LANGUAGE C AS '%s','test_citus_lifecycle_state'"%helper)
 # Real ordinary Citus rejects PREPARE, and new scoped cleanup must retain it.
 query(master,'BEGIN');query(master,'INSERT INTO cleanup_dist VALUES (-1,11)')
 query(master,"PREPARE TRANSACTION 'cleanup_no_scope'",reject='0A000');query(master,'ROLLBACK')
 assert query(master,'SELECT count(*) FROM cleanup_dist')==[(0,)]
 # Even an isolated test authorization cannot prepare with open task sockets.
 query(master,'BEGIN');query(master,'INSERT INTO cleanup_dist VALUES (-2,22)')
 query(master,"SELECT public.park_original(false,'cleanup_unparked')")
 query(master,"PREPARE TRANSACTION 'cleanup_open_socket'",reject='55000');query(master,'ROLLBACK')
 assert query(master,'SELECT count(*) FROM cleanup_dist')==[(0,)]
 expected=[]
 for i in range(1,13):
  commit=i%3!=0;gid='cleanup_local_%d'%i
  query(master,'BEGIN');query(master,'INSERT INTO cleanup_local VALUES (%s,%s)',(i,i*10))
  query(master,'INSERT INTO cleanup_dist VALUES (%s,%s)',(i,i*10))
  remote=query(master,'SELECT public.park_original(true,%s)',('cleanup_remote_%d'%i,))[0][0]
  query(master,psql.SQL('PREPARE TRANSACTION {}').format(psql.Literal(gid)))
  state=query(master,'SELECT public.lifecycle_state()')[0][0]
  assert state=={'connections':0,'cleanup_version':1},state
  assert query(master,'SELECT gid FROM pg_prepared_xacts WHERE gid=%s',(gid,))==[(gid,)]
  assert sorted(r[0] for r in query(worker,'SELECT gid FROM pg_prepared_xacts'))==sorted(remote)
  # The PREPARE cleanup must leave every prepared original invisible/unresolved.
  assert query(master,'SELECT count(*) FROM cleanup_local WHERE id=%s',(i,))==[(0,)]
  assert query(master,'SELECT count(*) FROM cleanup_dist WHERE id=%s',(i,))==[(0,)]
  for rgid in remote: finish(worker,rgid,commit)
  finish(master,gid,commit)
  if commit: expected.append((i,i*10))
  assert query(master,'SELECT id,value FROM cleanup_local ORDER BY id')==expected
  assert query(master,'SELECT id,value FROM cleanup_dist ORDER BY id')==expected
  assert query(master,'SELECT count(*) FROM pg_prepared_xacts')==[(0,)]
  assert query(worker,'SELECT count(*) FROM pg_prepared_xacts')==[(0,)]
  result['cycles'].append({'local_gid':gid,'remote_gids':remote,'commit':commit,'state_after_prepare':state});save()
 result['passed']=True
 result['artifacts']={str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in [prefix/'bin/postgres',prefix/'lib/postgresql/citus.so',helper]}
except BaseException:
 result['error']=traceback.format_exc();raise
finally:
 for c in connections:
  if not c.closed: c.close()
 for data in reversed(started):
  r=run([prefix/'bin/pg_ctl','-D',data,'-w','-t','25','-m','fast','stop'],'stop-'+data.name,user=True,check=False)
  if r.returncode: run([prefix/'bin/pg_ctl','-D',data,'-w','-t','15','-m','immediate','stop'],'stop-immediate-'+data.name,user=True,check=False)
 for _ in range(100):
  while True:
   try:
    pid,_=os.waitpid(-1,os.WNOHANG)
    if not pid: break
   except ChildProcessError: break
  if not any(processes().values()): break
  time.sleep(.05)
 result['cleanup']=processes();save()
 assert not any(result['cleanup'].values()),result['cleanup']
print(json.dumps({'passed':result['passed'],'cycles':len(result['cycles']),'queries':len(result['queries']),'result':str(root/'result.json')}))
