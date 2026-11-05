"""Validate the delivered extension scripts in a new database on prepared node57.
Only the marked disposable fixture; no change to existing business databases.
The database and original/new script hashes remain as evidence on failure.
"""
import hashlib,json,os,pathlib,socket,time,subprocess
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/fresh-extension-r128-r4';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'scripts':{}}
passfile=out/'pgpass.private'
with passfile.open('xb') as f:
 os.fchmod(f.fileno(),0o600)
 f.write((root/'pgpass').read_bytes().replace(b':postgres:postgres:',b':r128_fresh_install:postgres:'))
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(db,statement):
 item={'database':db,'sql':statement,'at':time.time()};r['calls'].append(item);save()
 c=psycopg2.connect(host='127.0.0.1',port=18757,user='postgres',dbname=db,passfile=str(root/'pgpass' if db=='postgres' else passfile),connect_timeout=10,options='-c statement_timeout=120000',application_name='r128-fresh-install');c.autocommit=True
 try:
  with c.cursor() as q:q.execute(statement);item['rows']=q.fetchall() if q.description else None;return item['rows']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'context':e.diag.context};raise
 finally:c.close();item['seconds']=time.time()-item['at'];save()
try:
 r['identity_before']=sql('postgres','SELECT partdist.pg_raft_node_identity_status()')[0][0]
 assert r['identity_before']['node_id']==57 and r['identity_before']['cluster_uuid']=='1dd4d518-2667-43e5-848c-a9fed74262ae'
 for package,ext in [('pg-partdist-src','pg_partdist'),('pg-raft-src','pg_raft')]:
  target=(pathlib.Path(subprocess.check_output(['/work/pg-install/bin/pg_config','--sharedir'],text=True).strip())/'extension')/(ext+'--1.0.sql')
  old=target.read_bytes();new=(pathlib.Path('/source')/package/'sql'/target.name).read_bytes()
  (out/(target.name+'.before')).write_bytes(old)
  r['scripts'][ext]={'old_sha256':hashlib.sha256(old).hexdigest(),'new_sha256':hashlib.sha256(new).hexdigest()};save()
  tmp=target.with_name(target.name+'.r128.tmp')
  with tmp.open('xb') as f:f.write(new);f.flush();os.fsync(f.fileno())
  os.chmod(tmp,0o644);tmp.replace(target)
  fd=os.open(target.parent,os.O_DIRECTORY);os.fsync(fd);os.close(fd)
 assert json.loads((root/'evidence/fresh-extension-r128-r3/result.json').read_text()).get('error')
 assert sql('postgres',"SELECT count(*) FROM pg_database WHERE datname='r128_fresh_install'")==[(1,)]
 sql('r128_fresh_install','CREATE EXTENSION citus')
 sql('r128_fresh_install','CREATE EXTENSION pg_partdist')
 sql('r128_fresh_install','CREATE EXTENSION pg_raft')
 r['functions']=sql('r128_fresh_install',"SELECT n.nspname,p.proname,pg_get_function_identity_arguments(p.oid),e.extname FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_depend d ON d.classid='pg_proc'::regclass AND d.objid=p.oid AND d.deptype='e' JOIN pg_extension e ON e.oid=d.refobjid WHERE e.extname IN ('pg_partdist','pg_raft') ORDER BY 1,2,3")
 for name in ('addr_exec','node_exec','replay_status','dtx_pending_count','pg_raft_group_status','replica_move_completed','cleanup_replica_move','remove_node','node_retirement_storage_status'):
  assert any(row[1]==name for row in r['functions']),name
 r['fresh_state']=sql('r128_fresh_install',"SELECT (SELECT count(*) FROM partdist.node_map),(SELECT count(*) FROM partdist.shard_identity),(SELECT count(*) FROM partdist.replica_move_intent),(SELECT count(*) FROM partdist.replica_move_completion),current_setting('shardpg.first_shard_coordinator')")
 assert r['fresh_state']==[(0,0,0,0,'on')]
 assert sql('postgres','SELECT partdist.pg_raft_node_identity_status()')[0][0]==r['identity_before']
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();passfile.unlink();raise
passfile.unlink()
print(json.dumps({'passed':True,'evidence':str(out)}))
