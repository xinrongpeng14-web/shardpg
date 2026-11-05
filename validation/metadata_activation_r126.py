"""Actual fixed metadata receipt reconstruction, atomic rollback and strict
physical receipt rejection in the single disposable test cluster. No rows or
constraints are manually committed; the negative physical deletion rolls back.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/install-move-retry-r126/result.json').read_text())['passed']
out=root/'evidence/metadata-activation-r126';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]};op='a3787aeb-01c9-43d6-9702-afa1ff39639a'
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def connect(fault=0):
 c=psycopg2.connect(host='127.0.0.1',port=18751,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options=f'-c statement_timeout=90000 -c lock_timeout=2000 -c citus.enable_ddl_propagation=off -c shardpg.test_activation_fault={fault}',application_name='r126-metadata-activation');c.autocommit=True;return c
def sql(s,args=(),fault=0):
 item={'sql':s,'args':args,'fault':fault,'at':time.time()};r['calls'].append(item);save();c=connect(fault)
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:c.close();item['seconds']=time.time()-item['at'];save()
try:
 r['before']=sql('SELECT relation_id FROM partdist.table_activation_local WHERE operation_id=%s ORDER BY relation_id',(op,))
 assert r['before']==[(18496,)]
 # This relation is a genuine admitted physical copy. Losing its receipt
 # must never take the new empty-logical-metadata reconstruction branch.
 c=connect();c.autocommit=False
 try:
  with c.cursor() as q:
   q.execute('DELETE FROM partdist.table_activation_local WHERE operation_id=%s AND relation_id=18496',(op,))
   try:q.execute('SELECT partdist.table_activation_local_check(18496,%s)',(op,));raise AssertionError('missing physical receipt accepted')
   except psycopg2.Error as e:r['physical_missing_receipt']={'code':e.pgcode,'message':e.diag.message_primary};assert e.pgcode=='55000' and 'receipt disagree' in e.diag.message_primary
 finally:c.rollback();c.close();save()
 assert sql('SELECT relation_id FROM partdist.table_activation_local WHERE operation_id=%s ORDER BY relation_id',(op,))==r['before']
 for fault in (1,2):
  try:sql('SELECT partdist.release_activation_fences(18363,%s)',(op,),fault);raise AssertionError('injected activation unexpectedly committed')
  except psycopg2.Error as e:assert e.pgcode=='58030' and 'injected activation failure' in e.diag.message_primary
  assert sql('SELECT relation_id FROM partdist.table_activation_local WHERE operation_id=%s ORDER BY relation_id',(op,))==r['before']
 assert sql('SELECT partdist.release_activation_fences(18363,%s)',(op,))==[(True,)]
 r['receipt']=sql('SELECT to_jsonb(t) FROM partdist.table_activation_local t WHERE operation_id=%s AND relation_id=18363',(op,))
 assert len(r['receipt'])==1 and r['receipt'][0][0]['incarnation']=='39aae49a-dd9e-481b-8102-b5184bac7823'
 assert sql('SELECT partdist.release_activation_fences(18363,%s)',(op,))==[(True,)]
 assert sql('SELECT to_jsonb(t) FROM partdist.table_activation_local t WHERE operation_id=%s AND relation_id=18363',(op,))==r['receipt']
 assert sql("SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")==[('on',0)]
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:r['error']=repr(e);save();raise
