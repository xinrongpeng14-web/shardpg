"""Exercise actual bootstrap PG WAL leg at a record/page boundary; already prepared empty placement only."""
import hashlib,json,pathlib,socket
import psycopg2
r=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (r/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
o=r/'evidence'/'bootstrap-wal-boundary-r32';o.mkdir(exist_ok=False);v={'scope':'existing empty nonvoting Citus placement at WAL page boundary, no business migration or VACU cleanup acceptance'}
def save():(o/'result.json').write_text(json.dumps(v,indent=2,default=str))
c=None
try:
 c=psycopg2.connect(host='127.0.0.1',port=18733,user='postgres',dbname='postgres',passfile=str(r/'pgpass'),connect_timeout=15);c.autocommit=True
 with c.cursor() as q:
  q.execute('SET shardpg.first_shard_coordinator=off; SET citus.enable_ddl_propagation=off')
  q.execute("CREATE FUNCTION pg_temp.r32_boundary(boolean) RETURNS text AS %s,'shardpg_test_wal_boundary' LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE",(str(r/'evidence'/'wal-boundary-r32-r2'/'probe.so'),))
  q.execute('SET shardpg.first_shard_coordinator=on; SET statement_timeout=20000')
  q.execute('SELECT partdist.pg_raft_local_incarnation_status(102010)');v['identity_before']=q.fetchone()[0]
  v['files_before']={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in (r/'node2').iterdir() if p.is_file() and (p.name.endswith('.102010') or p.name.startswith('pg_raft_local_incarnation.'))};save()
  q.execute('SELECT partdist.pg_raft_group_bootstrap_allocated(CASE WHEN pg_temp.r32_boundary(false) IS NOT NULL THEN 102010::bigint ELSE 0::bigint END)');v['bootstrap']=q.fetchone()[0]
  assert v['bootstrap']['status']=='already_prepared',v['bootstrap']
  q.execute('SELECT partdist.pg_raft_local_incarnation_status(102010)');v['identity_after']=q.fetchone()[0];assert v['identity_after']==v['identity_before']
  v['files_after']={name:hashlib.sha256((r/'node2'/name).read_bytes()).hexdigest() for name in v['files_before']};assert v['files_after']==v['files_before']
  q.execute("SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)");v['vacu_prepared']=q.fetchone();assert v['vacu_prepared']==('on',0)
 v['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(o),'bootstrap':v['bootstrap']}))
except BaseException as e:v['error']=repr(e);save();raise
finally:
 if c:c.close()
