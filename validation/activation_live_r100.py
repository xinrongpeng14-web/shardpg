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
assert json.loads((root/'evidence/table-readiness-r100/result.json').read_text())['passed']
out=root/'evidence/activation-live-r100';out.mkdir(exist_ok=False)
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
 r['structured_failure']=sql(3,'SELECT partdist.replica_verification_report(2147000000)')[0][0]
 assert r['structured_failure']['state']=='verification_failed' and r['structured_failure']['sqlstate']=='55000'
 op,manifest=sql(1,"SELECT operation_id::text,partdist.table_activation_manifest(operation_id) FROM partdist.shardpg_onboarding_operation WHERE table_oid='public.r29_witness_probe'::regclass")[0]
 r['operation']=op;r['manifest']=manifest;save()
 leader=sql(1,"SELECT (partdist.pg_raft_membership_status(0)->>'leader_node')::integer")[0][0]
 try:sql(leader,"SELECT partdist.pg_raft_group_propose(0,'OP_TABLE_ACTIVATE',%s)",(json.dumps(manifest),));raise AssertionError('generic activation proposal accepted')
 except psycopg2.Error as e:assert e.pgcode=='0A000'
 r['authorization_index']=retry(leader,'SELECT partdist.pg_raft_table_activation_propose(%s)',(json.dumps(manifest),))[0][0]
 assert r['authorization_index']>0
 deadline=time.monotonic()+90
 while True:
  auth={n:sql(n,'SELECT payload,control_index FROM partdist.table_activation_authorization WHERE operation_id=%s::uuid',(op,)) for n in ports}
  if all(v==[(manifest,r['authorization_index'])] for v in auth.values()):break
  assert time.monotonic()<deadline,'authorization projection pending';time.sleep(2)
 r['authorization_projections']=auth
 oid=sql(49,"SELECT 'public.r29_witness_probe'::regclass::oid")[0][0]
 before=local(49,oid,op);assert before[0]>0 and before[1]==0
 for point in (1,2):
  c=conn(49)
  try:
   execute(c,49,'SET shardpg.test_activation_fault=%s',(point,))
   try:execute(c,49,'SELECT partdist.release_activation_fences(%s::oid,%s::uuid)',(oid,op));raise AssertionError('injected fault did not fire')
   except psycopg2.Error as e:assert e.pgcode=='58030' and 'injected activation failure' in str(e)
  finally:c.close()
  assert local(49,oid,op)==before
 r['atomic_constraint_receipt_faults']=[1,2];save()
 # Send through actual libpq and intentionally never retrieve the original
 # query result. A fresh connection observes the durable receipt, then we
 # close the unread original connection and repeat the unchanged request.
 lib=ctypes.CDLL(ctypes.util.find_library('pq'))
 lib.PQconnectdb.argtypes=[ctypes.c_char_p];lib.PQconnectdb.restype=ctypes.c_void_p
 lib.PQstatus.argtypes=[ctypes.c_void_p];lib.PQstatus.restype=ctypes.c_int
 lib.PQsendQuery.argtypes=[ctypes.c_void_p,ctypes.c_char_p];lib.PQsendQuery.restype=ctypes.c_int
 lib.PQflush.argtypes=[ctypes.c_void_p];lib.PQflush.restype=ctypes.c_int
 lib.PQfinish.argtypes=[ctypes.c_void_p]
 handle=lib.PQconnectdb(f'host=127.0.0.1 port={ports[49]} user=postgres dbname=postgres passfile={root}/pgpass connect_timeout=10 application_name=r100-unread-reply'.encode())
 assert handle and lib.PQstatus(handle)==0
 try:
  command=f"SELECT partdist.release_activation_fences({oid}::oid,'{op}'::uuid)";r['unread_reply_command']={'node':49,'sql':command};save()
  assert lib.PQsendQuery(handle,command.encode())==1 and lib.PQflush(handle)==0
  deadline=time.monotonic()+90
  while local(49,oid,op)!=(0,1):
   assert time.monotonic()<deadline,'durable receipt not visible after unread reply';time.sleep(2)
 finally:lib.PQfinish(handle)
 assert sql(49,'SELECT partdist.release_activation_fences(%s::oid,%s::uuid)',(oid,op))[0][0]
 assert local(49,oid,op)==(0,1)
 r['unread_reply_retry_confirmed']=True;save()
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
