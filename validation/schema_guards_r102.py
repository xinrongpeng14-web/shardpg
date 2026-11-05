"""Real PG binary-layout inspection and transactional rejection of direct/cascading storage mutations; activation receipts survive normal restart."""
import json,pathlib,socket,time
import psycopg2
from psycopg2 import sql as ps
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-schema-guards-r102/result.json').read_text())['passed']
previous=json.loads((root/'evidence/activation-resume-r103/result.json').read_text());assert previous['passed']
out=root/'evidence/schema-guards-r102';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]};ports={1:18732,2:18733,3:18734,49:18749}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def conn(n):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=600000 -c lock_timeout=2000 -c citus.override_table_visibility=false -c citus.enable_ddl_propagation=off',application_name='r102-schema-guards');c.autocommit=True;return c
def execute(c,n,s,args=()):
 x={'node':n,'sql':s.as_string(c) if hasattr(s,'as_string') else s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:x['seconds']=time.time()-x['at'];save()
def sql(n,s,args=()):
 c=conn(n)
 try:return execute(c,n,s,args)
 finally:c.close()
try:
 r['binary']={n:sql(n,'SELECT partdist.replica_binary_format()')[0][0] for n in ports};assert all(v==r['binary'][1] for v in r['binary'].values())
 assert r['binary'][1]['postgres']==160014 and r['binary'][1]['block_size']==8192
 for n in (3,49):
  before=sql(n,"SELECT c.oid,c.relfilenode,n.nspname,c.relname FROM partdist.shard_identity s JOIN pg_class c ON c.oid=s.local_oid JOIN pg_namespace n ON n.oid=c.relnamespace ORDER BY 1")
  indexes=sql(n,"SELECT ns.nspname,c.relname FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_namespace ns ON ns.oid=c.relnamespace WHERE i.indrelid=(SELECT local_oid FROM partdist.shard_identity WHERE global_shard_id=102012) ORDER BY c.oid")
  statements=[('cascade','DROP SCHEMA public CASCADE'),('scope','REINDEX SCHEMA public'),('cluster','CLUSTER'),('alter_index',ps.SQL('ALTER INDEX {} SET (fillfactor=80)').format(ps.Identifier(*indexes[0])))]
  for label,statement in statements:
   c=conn(n)
   try:
    execute(c,n,'BEGIN')
    try:execute(c,n,statement);raise AssertionError('unguarded storage mutation: '+label)
    except psycopg2.Error as e:
     assert e.pgcode=='0A000' and any(v in e.diag.message_primary for v in ('immutable','verified replica retirement')),str(e)
   finally:
    execute(c,n,'ROLLBACK');c.close()
   after=sql(n,"SELECT c.oid,c.relfilenode,n.nspname,c.relname FROM partdist.shard_identity s JOIN pg_class c ON c.oid=s.local_oid JOIN pg_namespace n ON n.oid=c.relnamespace ORDER BY 1")
   assert after==before
   assert all(x[0] for x in sql(n,'SELECT partdist.replay_schema_ready(local_oid) FROM partdist.shard_identity'))
 r['activation_receipts']={n:sql(n,'SELECT relation_id,relfilenode,system_identifier,incarnation::text FROM partdist.table_activation_local WHERE operation_id=%s::uuid ORDER BY 1',(previous['operation'],)) for n in ports}
 assert all(r['activation_receipts'].values())
 r['schema_readiness']=sql(1,"SELECT partdist.replica_schema_readiness(operation_id) FROM partdist.shardpg_onboarding_operation WHERE table_oid='public.r29_witness_probe'::regclass")[0][0]
 assert r['schema_readiness']
 r['activation_retry']=sql(1,"SELECT * FROM shardpg.activate_table('public.r29_witness_probe')")
 assert r['activation_retry']==[tuple(x) for x in previous['activate']]
 r['vacu_prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports};assert all(v==('on',0) for v in r['vacu_prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-180000:])
 raise
