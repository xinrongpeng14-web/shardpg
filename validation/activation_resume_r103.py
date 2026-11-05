"""Actual control-authorized table activation, atomic local fault rollback and lost-reply retry. No replica cleanup or unsafe transaction-protocol override."""
import ctypes
import ctypes.util
import json
import pathlib
import socket
import time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
previous=json.loads((root/'evidence/activation-live-r100/result.json').read_text());assert previous['authorization_index']==514 and previous['atomic_constraint_receipt_faults']==[1,2] and previous['unread_reply_retry_confirmed']
out=root/'evidence/activation-resume-r103';out.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,49:18749}
r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def conn(n):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=600000 -c lock_timeout=2000',application_name='r100-activation');c.autocommit=True;return c
def execute(c,n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:x['seconds']=time.time()-x['at'];save()
def sql(n,s,args=()):
 c=conn(n)
 try:return execute(c,n,s,args)
 finally:c.close()
def retry(n,s,args=()):
 deadline=time.monotonic()+600
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014','08006','08001'):raise
  assert time.monotonic()<deadline,'stage not ready: '+s;time.sleep(3)
def local(n,oid,op):
 return sql(n,"SELECT (SELECT count(*) FROM pg_constraint WHERE conrelid=%s::oid AND conname IN ('shardpg_onboarding_write_fence','shardpg_learner_write_fence')),(SELECT count(*) FROM partdist.table_activation_local WHERE relation_id=%s::oid AND operation_id=%s::uuid)",(oid,oid,op))[0]
try:
 r['continued_from']='activation-live-r100';r['authorization_index']=previous['authorization_index'];op=previous['operation'];r['operation']=op
 for n in ports:
  sql(n,'SET citus.enable_ddl_propagation=off;'+pathlib.Path('/source/pg-partdist-src/sql/table_activation.sql').read_text())
 r['preserved_reply_receipt']=local(49,sql(49,"SELECT 'public.r29_witness_probe'::regclass::oid")[0][0],op)
 assert r['preserved_reply_receipt']==(0,1)
 for malformed in ("SELECT detail FROM shardpg.sync_replica_route(102012) WHERE true",
                   "SELECT pg_sleep(0) FROM shardpg.sync_replica_route(102012)",
                   "SELECT detail FROM shardpg.sync_replica_route(102012); SELECT 1"):
  try:sql(1,malformed);raise AssertionError('non-standalone management statement accepted')
  except psycopg2.Error as e:assert e.pgcode=='25001'
 r['activate']=retry(1,"SELECT * FROM shardpg.activate_table('public.r29_witness_probe')")
 assert r['activate'][0][0]=='table_active' and r['activate'][0][1]['control_index']==r['authorization_index']
 r['repeat']=retry(1,"SELECT * FROM shardpg.activate_table('public.r29_witness_probe')");assert r['repeat']==r['activate']
 r['receipts']={}
 for n in ports:
  logical=sql(n,"SELECT 'public.r29_witness_probe'::regclass::oid")[0][0]
  assert local(n,logical,op)==(0,1)
  for gid,physical in sql(n,'SELECT global_shard_id,local_oid FROM partdist.shard_identity WHERE global_shard_id IN (102012,102013) ORDER BY 1'):
   state=local(n,physical,op);r['receipts'][f'{n}:{gid}']=state
   if n in (3,49):assert state==(0,1)
   else:assert state[0]>0 and state[1]==0
 r['status']=sql(1,"SELECT partdist.shardpg_onboarding_status('public.r29_witness_probe'::regclass)")[0][0]
 assert r['status']['state']=='active'
 r['vacu_prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports};assert all(v==('on',0) for v in r['vacu_prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-180000:])
 raise
