"""Exercise the real guarded node-removal implementation after both business
replicas have moved and been cleaned. The public CLI validation flag stays
closed during this protocol acceptance; no runtime safety check is replaced.
This is not a claim that the CLI's first removal has already been accepted.
Only the explicitly marked disposable fixture is eligible.
"""
import hashlib,json,os,pathlib,socket,subprocess,time,uuid
import psycopg2

root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
for prerequisite in ('cleanup-populated-target-r129','business-vacu-r129-resume3-r133','business-replica-verify-r132'):
 assert json.loads((root/'evidence'/prerequisite/'result.json').read_text())['passed']
assert json.loads((root/'evidence/resume-node49-admission-r134-r2/result.json').read_text())['passed']
assert json.loads((root/'evidence/remove-node-protocol-r134/result.json').read_text()).get('error')
assert json.loads((root/'evidence/install-removal-wait-r135/result.json').read_text())['passed']
out=root/'evidence/remove-node-protocol-r135';out.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
original=json.loads((root/'evidence/remove-node-protocol-r134-r2/result.json').read_text());assert original.get('error') and not original.get('removed')
r={'scope':__doc__,'calls':[],'restarts':[],'original_partial_removal':'remove-node-protocol-r134-r2'};stopped=False;cached_peer=None
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',
   passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=20,
   options='-c statement_timeout=600000 -c lock_timeout=2000 -c citus.override_table_visibility=false',
   application_name='r135-real-node-removal');c.autocommit=True
  with c.cursor() as q:
   q.execute(s,args) if args else q.execute(s)
   item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
def data_history():
 return {p.name:hashlib.sha256(p.read_bytes()).hexdigest()
  for g in (102012,102013) for p in (root/'node49').glob('pg_raft*'+str(g)) if p.is_file()}
def control_history():
 return {p.name:hashlib.sha256(p.read_bytes()).hexdigest()
  for name in ('pg_raft_hardstate','pg_raft_seen','pg_raft_durable_log.0')
  if (p:=root/'node49'/name).is_file()}
def cached_sql(c,s,args=()):
 item={'node':49,'connection':'pre-removal-authenticated-peer','sql':s,'at':time.time()}
 r['calls'].append(item);save()
 try:
  with c.cursor() as q:
   q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall();return item['result']
 finally:item['seconds']=time.time()-item['at'];save()
def reject_rpc(c):
 # No mutation is expected, even for a higher-term peer already authenticated
 # before the seal. Keep the exact disk bytes before/after as evidence.
 before=control_history();assert len(before)==3
 term=r['control_before']['current_term']+100
 assert cached_sql(c,'SELECT partdist.pg_raft_rpc(%s)',(f'RV {term} 3 999999 999999 0',))==[('0 0',)]
 assert cached_sql(c,'SELECT partdist.pg_raft_append_entries(%s,3,0,0,0,NULL,NULL,NULL,NULL,0,NULL)',(term,))==[('0 0',)]
 assert control_history()==before,'retired node changed its term/vote or durable log'
 return before
def ctl(action):
 global stopped
 cmd=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),
  '/work/pg-install/bin/pg_ctl','-D',str(root/'node49'),'-w','-t','60']
 cmd+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node49/server.log'),'start']
 p=subprocess.run(cmd,capture_output=True,text=True,timeout=75)
 (out/(action+'.log')).write_text(p.stdout+p.stderr)
 r['restarts'].append({'action':action,'code':p.returncode});save()
 assert p.returncode==0;stopped=action=='stop'
try:
 r['precheck']=sql(1,"SELECT * FROM shardpg.remove_node_check('127.0.0.1',18749)")
 failures=[x for x in r['precheck'] if not x[1]]
 assert len(failures)==1 and failures[0][0]=='control_group_removal_supported', failures
 r['registered_nodes']=sql(1,'SELECT node_id,hostname,port,status FROM partdist.node_map ORDER BY node_id')
 registered_nodes=[n for n,host,port,status in r['registered_nodes']]
 assert 49 in registered_nodes and all(n in ports and host=='127.0.0.1' and port==ports[n] and status=='active' for n,host,port,status in r['registered_nodes'])
 r['registered_before']=sql(1,'SELECT partdist.pg_raft_registered_node_identity(49)')[0][0]
 r['control_before']=original['control_before']
 r['control_current_before_retry']=sql(1,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
 assert r['control_before']['phase']=='stable' and 49 in r['control_before']['committed_voters']
 assert r['control_current_before_retry']['phase']=='stable' and 49 not in r['control_current_before_retry']['committed_voters']
 assert r['control_current_before_retry']['config_index']==671
 assert r['registered_before']['state']=='active'
 r['storage_before']=sql(49,'SELECT partdist.node_retirement_storage_status()')[0][0]
 assert r['storage_before']['idle'] and r['storage_before']['blockers']==[]
 r['data_history']=data_history();assert r['data_history']
 r['cleanup_receipts']=sql(49,'SELECT to_jsonb(r) FROM partdist.replica_cleanup_receipt r ORDER BY group_id')
 sender=sql(3,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
 cached_peer=psycopg2.connect(host='127.0.0.1',port=18749,user='postgres',dbname='postgres',
  passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=90000',
  application_name='r134-retirement-cached-peer');cached_peer.autocommit=True
 hello_args=(psycopg2.Binary(uuid.UUID(sender['cluster_uuid']).bytes),
  [x['node_id'] for x in sender['genesis']],
  psycopg2.Binary((root/'node3/pg_raft_node_genesis').read_bytes()),
  sender['system_identifier'],psycopg2.Binary(uuid.UUID(sender['incarnation']).bytes))
 hello='SELECT partdist.pg_raft_peer_hello_v2(%s,%s,3,49,%s,%s,%s)'
 expected=r['registered_before']
 assert cached_sql(cached_peer,hello,hello_args)==[(f"49:{expected['system_identifier']}:{expected['incarnation']}",)]
 deadline=time.monotonic()+1800
 while True:
  try:
   r['removed']=json.loads(sql(1,"SELECT * FROM shardpg.remove_node('127.0.0.1',18749)")[0][0])
   assert r['removed']['state']=='complete' and r['removed']['request_id']=='fde12bf8-73f9-45a2-baed-fc8f26912ddc';break
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014','08006'):raise
  assert time.monotonic()<deadline,'original removal remains pending; retain node, receipts and identity history'
  time.sleep(5)
 r['intent']=sql(1,'SELECT to_jsonb(i) FROM partdist.node_removal_intent i WHERE operation_key=%s',(r['removed']['operation_key'],))
 r['changes']=sql(1,'SELECT group_id,change_action,change_id FROM partdist.scale_operation_change WHERE operation_key=%s',(r['removed']['operation_key'],))
 r['survivors']={}
 # node47 was prepared but never admitted. Only actual registered surviving
 # addresses must apply this retirement; do not invent a membership for it.
 for n in registered_nodes:
  if n==49:continue
  m=sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
  ident=sql(n,'SELECT partdist.pg_raft_registered_node_identity(49)')[0][0]
  assert m['phase']=='stable' and 49 not in m['committed_voters'] and 49 not in m['learners']
  assert ident['state']=='retired' and ident['incarnation']==r['registered_before']['incarnation']
  counts=sql(n,"SELECT (SELECT count(*) FROM partdist.node_map WHERE node_id=49), (SELECT count(*) FROM pg_dist_node WHERE nodename='127.0.0.1' AND nodeport=18749), (SELECT count(*) FROM partdist.partition_map WHERE primary_node=49 OR 49=ANY(secondary_nodes)), (SELECT count(*) FROM pg_prepared_xacts), partdist.dtx_pending_count(), (SELECT count(*) FROM partdist.dtx_coord_tx)")[0]
  assert counts==(0,0,0,0,0,0), (n,counts)
  r['survivors'][n]={'control':m,'identity':ident,'counts':counts};save()
 # Group zero has a permanent shared-memory slot; its durable node seal
 # fences participation rather than recycling that slot. Data slots retire.
 r['control_slot_after']=sql(49,'SELECT partdist.pg_raft_group_lifetime_status(0)')[0][0]
 r['seal']=sql(49,'SELECT partdist.pg_raft_node_retirement_status()')[0][0]
 assert r['seal']['state']=='retired' and r['seal']['removal_request']==r['removed']['request_id']
 r['cached_rpc_rejected_history']=reject_rpc(cached_peer)
 assert cached_sql(cached_peer,hello,hello_args)==[(None,)],'retired node accepted a fresh peer handshake'
 cached_peer.close();cached_peer=None
 assert data_history()==r['data_history']
 assert sql(49,'SELECT to_jsonb(r) FROM partdist.replica_cleanup_receipt r ORDER BY group_id')==r['cleanup_receipts']
 for g in (102012,102013):
  assert not sql(49,'SELECT partdist.pg_raft_group_lifetime_status(%s)',(g,))[0][0]['present']
 ctl('stop')
 command=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py',
  '--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres',
  '--psql','/work/pg-install/bin/psql','--timeout','600','--connect-timeout','20','remove-node','--host','127.0.0.1','--port','18749']
 p=subprocess.run(command,env=dict(os.environ,PGPASSFILE=str(root/'pgpass')),capture_output=True,text=True,timeout=660)
 (out/'cli-completed-offline.log').write_text(p.stdout+p.stderr)
 r['cli_completed_offline']={'command':command,'code':p.returncode};save();assert p.returncode==0
 reply=json.loads(p.stdout.splitlines()[0]);assert reply['completed_retry'] and not reply['target_probe_required']
 assert reply['request_id']==r['removed']['request_id']
 # The original migration receipts must also remain observable after RNI
 # retirement and address removal, not just while the source is registered.
 r['migration_completed_offline']=[]
 for group,key in ((102012,'move:4:-2147483648:49:51'),(102013,'move:4:0:49:51')):
  migration_command=command[:command.index('remove-node')]+['cleanup-replica','--operation-key',key]
  p=subprocess.run(migration_command,env=dict(os.environ,PGPASSFILE=str(root/'pgpass')),
   capture_output=True,text=True,timeout=660)
  (out/f'cli-migration-{group}-retired-offline.log').write_text(p.stdout+p.stderr)
  r['migration_completed_offline'].append({'command':migration_command,'code':p.returncode});save()
  assert p.returncode==0
  completed=json.loads(p.stdout.splitlines()[0])
  assert completed['stage']=='complete' and completed['detail']['operation_key']==key
  assert completed['detail']['historical_completion'] and not completed['detail']['source_probe_required']
  assert not completed['detail']['current_target_health_checked']
 ctl('start')
 r['control_slot_after_restart']=sql(49,'SELECT partdist.pg_raft_group_lifetime_status(0)')[0][0]
 r['seal_after_restart']=sql(49,'SELECT partdist.pg_raft_node_retirement_status()')[0][0]
 assert r['seal_after_restart']==r['seal'] and data_history()==r['data_history']
 cached_peer=psycopg2.connect(host='127.0.0.1',port=18749,user='postgres',dbname='postgres',
  passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=90000',
  application_name='r134-retirement-restart-peer');cached_peer.autocommit=True
 assert cached_sql(cached_peer,hello,hello_args)==[(None,)]
 r['restart_rpc_rejected_history']=reject_rpc(cached_peer)
 cached_peer.close();cached_peer=None
 for g in (102012,102013):
  assert not sql(49,'SELECT partdist.pg_raft_group_lifetime_status(%s)',(g,))[0][0]['present']
 r['retry_after_restart']=json.loads(sql(1,"SELECT * FROM shardpg.remove_node('127.0.0.1',18749)")[0][0])
 assert r['retry_after_restart']['completed_retry'] and r['retry_after_restart']['request_id']==r['removed']['request_id']
 assert sql(1,'SELECT to_jsonb(i) FROM partdist.node_removal_intent i WHERE operation_key=%s',(r['removed']['operation_key'],))==r['intent']
 assert sql(1,'SELECT group_id,change_action,change_id FROM partdist.scale_operation_change WHERE operation_key=%s',(r['removed']['operation_key'],))==r['changes']
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:
   f.seek(max(0,p.stat().st_size-200000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
finally:
 if cached_peer:cached_peer.close()
 if stopped:ctl('start')
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
