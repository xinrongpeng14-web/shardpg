"""Install only fixed management SQL in the marked disposable cluster, while
the r126 switch and its exact retry have completed. Retain the original operation,
request UUIDs, two voting copies and removed source. No binary restart.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/switch-business-migration-r126-resume/result.json').read_text())['passed']
assert json.loads((root/'evidence/reconcile-handover-r124/result.json').read_text())['passed']
out=root/'evidence/install-completion-r127';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'installed':[],'inventory':{}}
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,statement,args=(),label=None):
 item={'node':n,'at':time.time(),'label':label,'sql':None if label else statement};r['calls'].append(item);save()
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=10,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r127-install-completion');c.autocommit=True
 try:
  with c.cursor() as q:q.execute(statement,args) if args else q.execute(statement);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:c.close();item['seconds']=time.time()-item['at'];save()
try:
 # No management work is started by this inventory. Wait for the explicitly
 # cancelled outer/remote statements to drain before replacing their SQL.
 deadline=time.monotonic()+240
 while True:
  active=[]
  for n in (1,3,49,51):
   rows=sql(n,"SELECT pid,application_name,left(query,200) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active' AND (query LIKE 'SELECT * FROM shardpg.switch_replica_move(%%' OR query LIKE 'SELECT detail FROM shardpg.activate_table(%%' OR query LIKE 'SELECT detail FROM shardpg.sync_replica_route(%%' OR query LIKE 'SELECT partdist.pg_raft_group_verify_replicas(%%')")
   active.extend([[n,*row] for row in rows])
  if not active:break
  r['draining']=active;save();assert time.monotonic()<deadline,'original management statements remain in flight; do not replace/restart them';time.sleep(3)
 r['changes_before']=sql(1,"SELECT group_id,change_action,change_id FROM partdist.scale_operation_change WHERE operation_key='move:4:0:49:51' ORDER BY group_id,change_action")
 for n in ports:
  for name in ('table_activation','replica_move_cleanup','replica_move_prepare','replica_move_switch','node_retirement','node_removal'):
   body=pathlib.Path('/source/pg-partdist-src/sql/'+name+'.sql').read_text()
   r.setdefault('source_hashes',{})[name]=hashlib.sha256(body.encode()).hexdigest();save()
   sql(n,'BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+body+'\nCOMMIT;',label=name)
  r['installed'].append(n);save()
 for n in ports:r['inventory'][n]=sql(n,'SELECT partdist.node_retirement_storage_status()')[0][0];save()
 assert not r['inventory'][49]['idle'] and any(b['kind']=='shard_identities' for b in r['inventory'][49]['blockers'])
 assert sql(1,"SELECT partdist.node_removal_completed('unknown-test-operation') IS NULL,partdist.replica_move_completed('unknown-test-operation') IS NULL,partdist.node_removal_completed_endpoint('unused-test-endpoint',19999) IS NULL")==[(True,True,True)]
 try:
  sql(1,"SELECT partdist.replica_move_activate('move:4:0:49:51',102013)")
  raise AssertionError('internal activation helper accepted an arbitrary top-level invocation')
 except psycopg2.Error as e:assert e.pgcode=='25001'
 assert sql(1,"SELECT group_id,change_action,change_id FROM partdist.scale_operation_change WHERE operation_key='move:4:0:49:51' ORDER BY group_id,change_action")==r['changes_before']
 auth=sql(1,"SELECT partdist.table_activation_metadata_authority('a3787aeb-01c9-43d6-9702-afa1ff39639a')")[0][0]
 assert auth['schema']==sql(51,"SELECT partdist.replica_schema_signature('public.r29_witness_probe'::regclass)")[0][0]
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:r['error']=repr(e);save();raise
