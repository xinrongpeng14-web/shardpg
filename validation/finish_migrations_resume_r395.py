"""Finish the original 51-to-47 business migrations through public CLI stages.
Verify unchanged request UUIDs, route/configuration, retained target data, source
physical cleanup, actual node drain/removal, offline retries and retired restart.
Resume original r154 after its zero-length delayed-unlink assertion. No repeated first-group switching/cleanup or business writes. Only the exact disposable cluster is authorized. No direct metadata edits.
"""
import hashlib,json,os,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prep=json.loads((root/'evidence/prepare-fault-replicas-r149/result.json').read_text());assert prep['passed']
for name in ('business-vacu-r161-resume','native-r143-resume-r337','business-resume-r360'):
 assert json.loads((root/'evidence'/name/'result.json').read_text())['passed']
target_restart=root/'evidence/migration-target-restart-r343/result.json'
if not target_restart.exists():
 subprocess.run(['python3','/source/validation/restart_migration_target_r343.py'],check=True)
assert json.loads(target_restart.read_text())['passed']
coverage=root/'evidence/identity-delivery-negative-r222/result.json'
if not coverage.exists():
 subprocess.run(['python3','/source/validation/identity_delivery_negative_r222.py'],check=True)
assert json.loads(coverage.read_text())['passed']
out=root/'evidence/finish-migrations-resume-r395';out.mkdir(exist_ok=False)
prior_path=root/'evidence/finish-migrations-r154/result.json'
r=json.loads(prior_path.read_text())
assert r.get('error')=='AssertionError()' and 'post_move_business' not in r
assert set(r['groups'])=={'102012'}
assert r['groups']['102012']['cleanup']['stage']=='complete'
assert r['groups']['102012']['cleanup_retry']['detail']['completed_retry']
r['prior_evidence']=str(prior_path);r['prior_error']=r.pop('error')
r['calls']=[];r['commands']=[]
r['before_business']={int(g):[tuple(row) for row in rows] for g,rows in r['before_business'].items()}
r['target_identity']=[tuple(row) for row in r['target_identity']]
r['source_other_identity']=[tuple(row) for row in r['source_other_identity']]
r['groups']={int(g):item for g,item in r['groups'].items()}
r['groups'][102012]['receipt']=[tuple(row) for row in r['groups'][102012]['receipt']]
conns={};stopped=False
ports={1:18732,2:18733,3:18734,47:18747,51:18751}
cli=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py',
 '--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres',
 '--psql','/work/pg-install/bin/psql','--timeout','600','--connect-timeout','30']
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  c=conns.get(n)
  if c is None or c.closed:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=30,options='-c statement_timeout=300000 -c lock_timeout=2000 -c citus.override_table_visibility=false',application_name='r154-migration-closure');c.autocommit=True;conns[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint,'context':e.diag.context}
  c=conns.pop(n,None)
  if c:c.close()
  raise
 finally:x['seconds']=time.time()-x['at'];save()
def ready(n,s,args=(),budget=1200):
 end=time.monotonic()+budget
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in (None,'55000','55P03','57014','08006') or time.monotonic()>end:raise
   time.sleep(5)
def run(command,label,codes=(0,),timeout=660):
 x={'command':command,'label':label,'at':time.time()};r['commands'].append(x);save()
 p=subprocess.run(command,env=dict(os.environ,PGPASSFILE=str(root/'pgpass')),capture_output=True,text=True,timeout=timeout)
 (out/(label+'.log')).write_text(p.stdout+p.stderr);x['code']=p.returncode;x['seconds']=time.time()-x['at'];save();assert p.returncode in codes,(label,p.returncode)
 return p

def operation(action,key,stage):
 end=time.monotonic()+2400;attempt=0
 while True:
  attempt+=1;p=run(cli+[action,'--operation-key',key],f'{action}-{key.replace(":","-")}-{len(r["commands"])}',codes=(0,1,2))
  if p.returncode==0:
   answer=json.loads(p.stdout.splitlines()[0]);assert answer['stage']==stage and answer['detail']['operation_key']==key;return answer
  assert time.monotonic()<end,'original management request remains pending; retain history and replicas'
  time.sleep(5)
def source_ctl(action):
 global stopped
 c=conns.pop(51,None)
 if c:c.close()
 command=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),'/work/pg-install/bin/pg_ctl','-D',str(root/'node51'),'-w','-t','60']
 command+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node51/server.log'),'start']
 if action=='stop':stopped=True
 run(command,f'{action}-source-{len(r["commands"])}',timeout=90)
 if action=='start':stopped=False

def business_rows(g):
 leader=ready(1,'SELECT partdist.group_leader_now(%s,ARRAY[3,47,51])',(g,))[0][0]
 assert leader in (3,47,51)
 return ready(leader,f'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_{g} ORDER BY id')
def history():
 return {p.name:hashlib.sha256(p.read_bytes()).hexdigest() for g in (102012,102013) for p in (root/'node51').glob('pg_raft*'+str(g)) if p.is_file()}

def post_move_business():
 # Exercise actual writes through the new placement after source cleanup and
 # node retirement. Observing historical rows alone would miss a broken VACU
 # handoff, unreleased target fence or Citus placement on the new worker.
 x=r['post_move_business']={'scope':'new real VACU transaction after complete removal; no lost COMMIT is retried'};save()
 leaders={g:ready(1,'SELECT partdist.group_leader_now(%s,ARRAY[3,47])',(g,))[0][0] for g in (102012,102013)}
 assert set(leaders.values())<=set((3,47))
 if len(set(leaders.values()))==1:
  source=leaders[102012];target=47 if source==3 else 3
  ready(source,'SELECT partdist.pg_raft_group_verify_replicas(102012)')
  x['transfer']=ready(source,'SELECT partdist.pg_raft_group_transfer_leader(102012,%s,90000)',(target,))[0][0];save()
 for g in leaders:
  ready(1,'SELECT * FROM shardpg.sync_replica_route(%s)',(g,))
 leaders={g:ready(1,'SELECT partdist.group_leader_now(%s,ARRAY[3,47])',(g,))[0][0] for g in leaders}
 assert set(leaders.values())=={3,47};x['leaders']=leaders;save()
 x['proofs']={}
 for g,n in leaders.items():
  proof=ready(n,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
  assert proof['committed_voters']==[3,47] and proof['state']=='voting_replicas_verified'
  assert ready(1,'SELECT primary_node FROM partdist.partition_map WHERE partition_id=%s::oid',(g,))==[(n,)]
  x['proofs'][g]=proof;save()
 for n in (1,2,3,47):
  assert sql(n,"SELECT current_setting('shardpg.first_shard_coordinator')")==[('on',)]
 pairs=sql(1,"SELECT i,get_shard_id_for_distribution_column('public.r29_witness_probe'::regclass,i::bigint) FROM generate_series(1710001,1710040) i")
 chosen={g:next(i for i,s in pairs if s==g) for g in leaders}
 payload={g:''.join(hashlib.sha256(f'r171-postmove:{g}:{i}'.encode()).hexdigest() for i in range(4)) for g in leaders}
 expected=sorted((chosen[g],256,hashlib.md5(payload[g].encode()).hexdigest()) for g in leaders)
 x['chosen']=chosen;x['expected']=expected;save()
 check='SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id'
 sql(1,'BEGIN')
 for g,i in chosen.items():
  assert sql(1,'SELECT count(*) FROM public.r29_witness_probe WHERE id=%s',(i,))==[(0,)]
  sql(1,'INSERT INTO public.r29_witness_probe(id,payload) VALUES(%s,%s)',(i,payload[g]))
 x['commit_started']=True;save()
 sql(1,'COMMIT');x['commit_returned']=True;save()
 def read_back():
  # VACU reads also create distributed transaction state. Preserve the first
  # failure and its transaction identity before starting another request;
  # retries here must not hide an unresolved control reply behind new reads.
  rows=sql(1,check,(list(chosen.values()),))
  assert rows==expected;return rows
 x['after_commit']=read_back();save()
 sql(1,'BEGIN')
 for i in chosen.values():sql(1,"UPDATE public.r29_witness_probe SET payload='post-move-rollback' WHERE id=%s",(i,))
 sql(1,'ROLLBACK');x['rollback_returned']=True;save()
 x['after_rollback']=read_back();save()
 # Recheck all old rows, not just the two new inserts, in both migrated groups.
 for g in leaders:
  expected_group=sorted([tuple(row) for row in r['before_business'][g]]+[row for row in expected if row[0]==chosen[g]])
  assert business_rows(g)==expected_group
 end=time.monotonic()+600
 while True:
  x['cleanup']={n:sql(n,'SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)')[0] for n in (1,2,3,47,51)};save()
  if all(v==(0,0,0) for v in x['cleanup'].values()):break
  assert time.monotonic()<end,'post-migration VACU transaction cleanup remains pending';time.sleep(5)
 assert history()==r['retained_data_history']
 assert sql(51,'SELECT partdist.pg_raft_node_retirement_status()')[0][0]==r['seal']
 x['passed']=True;save()
try:
 # Resume after the already successful first cleanup. PostgreSQL mdunlink
 # keeps zero-length main forks until the next checkpoint to prevent relfile
 # number reuse before DROP recovery is safe. Do not delete these files.
 # Existing receipt, retired lifetime, identities and both data sets were
 # verified in r154; retain that evidence instead of rerunning business work.
 for g in (102012,):
  item=r['groups'][g];item['physical_files']=[]
  for mapping in item['source_mapping']['fileset']:
   assert mapping['local_spc']==1663 and mapping['local_db']==5
   rel=str(mapping['local_relnum'])
   left=[p for p in (root/'node51/base/5').iterdir() if p.name==rel or p.name.startswith((rel+'.',rel+'_'))]
   assert all(p.name==rel and p.stat().st_size==0 and p.stat().st_blocks==0 for p in left)
   item['physical_files'].append({'relation':rel,'pending_checkpoint_unlink':[p.name for p in left],'allocated_data_blocks':0})
  assert (root/f'node51/pg_parwal/{item["source_oid"]}/retired_storage').is_file()
 save()
 for g in (102013,):
  key=prep['groups'][str(g)]['first_prepare']['detail']['operation_key'];item=r['groups'][g]={'key':key}
  item['source_oid']=sql(51,'SELECT local_oid::bigint FROM partdist.shard_identity WHERE global_shard_id=%s',(g,))[0][0]
  item['source_mapping']=sql(51,'SELECT partdist.replay_mapping_status(%s::oid)',(item['source_oid'],))[0][0]
  assert item['source_mapping']['state']=='present' and item['source_mapping']['durable_verified']
  item['switch']=operation('switch-replica',key,'route_committed')
  changes=sql(1,'SELECT group_id,change_action,change_id FROM partdist.scale_operation_change WHERE operation_key=%s ORDER BY group_id,change_action',(key,))
  item['switch_retry']=operation('switch-replica',key,'route_committed')
  assert sql(1,'SELECT group_id,change_action,change_id FROM partdist.scale_operation_change WHERE operation_key=%s ORDER BY group_id,change_action',(key,))==changes
  item['changes']=changes
  for n in (3,47,51):
   m=ready(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0]
   assert m['phase']=='stable' and m['committed_voters']==[3,47] and m['learners']==[]
   if n==51:assert not m['local_voter']
  assert business_rows(g)==r['before_business'][g]
  # Source must still exist until the product has verified target recovery,
  # configuration and route and completes its own durable cleanup stages.
  assert sql(51,'SELECT EXISTS(SELECT 1 FROM pg_class WHERE oid=%s::oid)',(item['source_oid'],))==[(True,)]
  item['cleanup']=operation('cleanup-replica',key,'complete')
  item['receipt']=sql(51,'SELECT to_jsonb(x) FROM partdist.replica_cleanup_receipt x WHERE operation_key=%s AND group_id=%s',(key,g))
  assert len(item['receipt'])==1
  item['cleanup_retry']=operation('cleanup-replica',key,'complete')
  assert sql(51,'SELECT to_jsonb(x) FROM partdist.replica_cleanup_receipt x WHERE operation_key=%s AND group_id=%s',(key,g))==item['receipt']
  assert sql(51,'SELECT EXISTS(SELECT 1 FROM pg_class WHERE oid=%s::oid),EXISTS(SELECT 1 FROM partdist.shard_identity WHERE global_shard_id=%s)',(item['source_oid'],g))==[(False,False)]
  assert not sql(51,'SELECT partdist.pg_raft_group_lifetime_status(%s)',(g,))[0][0]['present']
  assert sql(51,'SELECT partdist.pg_raft_local_incarnation_status(%s)',(g,))[0][0]['state']=='retired'
  assert sql(47,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')==r['target_identity']
  for other in (102012,102013):assert business_rows(other)==r['before_business'][other]
  item['physical_files']=[]
  for mapping in item['source_mapping']['fileset']:
   assert mapping['local_spc']==1663 and mapping['local_db']==5
   rel=str(mapping['local_relnum']);left=[p.name for p in (root/'node51/base/5').iterdir() if p.name==rel or p.name.startswith((rel+'.',rel+'_'))]
   assert all(name==rel and (root/'node51/base/5'/name).stat().st_size==0 and (root/'node51/base/5'/name).stat().st_blocks==0 for name in left)
   item['physical_files'].append({'relation':rel,'pending_checkpoint_unlink':left,'allocated_data_blocks':0})
  assert (root/f'node51/pg_parwal/{item["source_oid"]}/retired_storage').is_file();save()
 assert sql(51,'SELECT to_jsonb(i) FROM partdist.shard_identity i WHERE global_shard_id NOT IN (102012,102013) ORDER BY global_shard_id')==r['source_other_identity']
 assert r['source_other_identity']==[],'node still owns another shard; must not shrink it'
 r['retained_data_history']=history();assert r['retained_data_history']
 source_ctl('stop');source_ctl('start')
 # The planned normal source restart includes PostgreSQL's shutdown
 # checkpoint. Now every retired physical relation name must be gone.
 r['physical_files_after_normal_restart']={}
 for g,item in r['groups'].items():
  remaining=[]
  for mapping in item['source_mapping']['fileset']:
   rel=str(mapping['local_relnum'])
   remaining += [p.name for p in (root/'node51/base/5').iterdir() if p.name==rel or p.name.startswith((rel+'.',rel+'_'))]
  r['physical_files_after_normal_restart'][g]=remaining;save();assert not remaining
 for g,item in r['groups'].items():operation('cleanup-replica',item['key'],'complete')
 assert history()==r['retained_data_history']
 r['drained_storage']=ready(51,'SELECT partdist.node_retirement_storage_status()')[0][0]
 assert r['drained_storage']['idle'] and r['drained_storage']['blockers']==[]
 run(cli+['remove-node','--host','127.0.0.1','--port','18751','--check'],'remove-precheck')
 end=time.monotonic()+2400
 while True:
  p=run(cli+['remove-node','--host','127.0.0.1','--port','18751'],f'remove-{len(r["commands"])}',codes=(0,1,2))
  if p.returncode==0:
   removed=ready(1,"SELECT partdist.node_removal_completed_endpoint('127.0.0.1',18751)")[0][0];assert removed['state']=='complete';r['removed']=removed;save();break
  assert time.monotonic()<end,'original node removal remains pending';time.sleep(5)
 key=removed['operation_key'];intent=sql(1,'SELECT to_jsonb(i) FROM partdist.node_removal_intent i WHERE operation_key=%s',(key,));r['removal_intent']=intent
 for n in (1,2,3,47):
  m=ready(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
  assert m['phase']=='stable' and m['committed_voters']==[1,2,3,47] and m['learners']==[]
  assert sql(n,'SELECT partdist.pg_raft_registered_node_identity(51)')[0][0]['state']=='retired'
  assert sql(n,"SELECT (SELECT count(*) FROM partdist.node_map WHERE node_id=51),(SELECT count(*) FROM pg_dist_node WHERE nodename='127.0.0.1' AND nodeport=18751),(SELECT count(*) FROM partdist.partition_map WHERE primary_node=51 OR 51=ANY(secondary_nodes)),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)")==[(0,0,0,0,0,0)]
 seal=sql(51,'SELECT partdist.pg_raft_node_retirement_status()')[0][0];assert seal['state']=='retired';r['seal']=seal
 source_ctl('stop')
 p=run(cli+['remove-node','--host','127.0.0.1','--port','18751'],'remove-completed-offline')
 answer=json.loads(p.stdout.splitlines()[0]);assert answer['completed_retry'] and answer['request_id']==removed['request_id'] and not answer['target_probe_required']
 for item in r['groups'].values():operation('cleanup-replica',item['key'],'complete')
 source_ctl('start')
 assert sql(51,'SELECT partdist.pg_raft_node_retirement_status()')[0][0]==seal
 assert sql(1,'SELECT to_jsonb(i) FROM partdist.node_removal_intent i WHERE operation_key=%s',(key,))==intent
 assert history()==r['retained_data_history']
 for g in (102012,102013):assert business_rows(g)==r['before_business'][g]
 post_move_business()
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if stopped:
  try:source_ctl('start')
  except BaseException as e:r['restore_error']=repr(e);save()
 for c in conns.values():c.close()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
