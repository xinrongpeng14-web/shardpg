"""Install actual runtime/reserved group capacity accounting after populated
target preparation and its exact retry complete. Preserve identities, original
operation UUIDs and every replica. Only this disposable fixture, no restart.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/prepare-populated-target-r129-r3/result.json').read_text())['passed']
assert json.loads((root/'evidence/reconcile-handover-r124/result.json').read_text())['passed']
out=root/'evidence/install-capacity-r130';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'installed':[],'inventory':{}}
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,statement,args=(),label=None):
 item={'node':n,'at':time.time(),'label':label,'sql':None if label else statement};r['calls'].append(item);save()
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=10,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r130-install-capacity');c.autocommit=True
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
   rows=sql(n,"SELECT pid,application_name,left(query,200) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active' AND (application_name IN ('shardpgctl','r129-populated-target') OR query LIKE 'SELECT * FROM shardpg.prepare_replica_move(%%' OR query LIKE 'SELECT * FROM shardpg.cleanup_replica_move(%%' OR query LIKE 'SELECT partdist.cleanup_retired_replica(%%' OR query LIKE 'SELECT * FROM shardpg.switch_replica_move(%%' OR query LIKE 'SELECT detail FROM shardpg.activate_table(%%' OR query LIKE 'SELECT detail FROM shardpg.sync_replica_route(%%' OR query LIKE 'SELECT partdist.pg_raft_group_verify_replicas(%%')")
   active.extend([[n,*row] for row in rows])
  if not active:break
  r['draining']=active;save();assert time.monotonic()<deadline,'original management statements remain in flight; do not replace/restart them';time.sleep(3)
 r['changes_before']=sql(1,"SELECT group_id,change_action,change_id FROM partdist.scale_operation_change WHERE operation_key='move:4:0:49:51' ORDER BY group_id,change_action")
 for n in ports:
  for name in ('node_admission','replica_move_prepare'):
   body=pathlib.Path('/source/pg-partdist-src/sql/'+name+'.sql').read_text()
   r.setdefault('source_hashes',{})[name]=hashlib.sha256(body.encode()).hexdigest();save()
   sql(n,'BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+body+'\nCOMMIT;',label=name)
  r['installed'].append(n);save()
 assert sql(49,"SELECT current_setting('shardpg.test_replica_cleanup_fault')")==[('0',)]
 r['capacities']={n:sql(n,'SELECT partdist.node_group_capacity()')[0][0] for n in ports}
 for n,ids in {1:[0],2:[0,102010],3:[0,102011,102012,102013],49:[0,102012],51:[0,102012,102013],47:[0],57:[0]}.items():
  assert r['capacities'][n]['group_ids']==ids,(n,r['capacities'][n])
  assert r['capacities'][n]['groups']==len(ids)
 r['legacy_target_count']=sql(51,'SELECT count(*) FROM partdist.raft_group')[0][0]
 assert r['legacy_target_count']<r['capacities'][51]['groups'],'fixture must expose the actual old undercount'
 r['target_observation']=sql(51,'SELECT partdist.node_admission_observation()')[0][0]
 assert r['target_observation']['groups']==3 and r['target_observation']['group_ids']==[0,102012,102013]
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:r['error']=repr(e);save();raise
