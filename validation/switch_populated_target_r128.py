"""Actual JOINT/FINAL business replica replacement, same-key retry and reads after a protocol-driven target leader transfer. Source storage remains until a separate cleanup test."""
import json,os,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prep=json.loads((root/'evidence/prepare-populated-target-r128/result.json').read_text());assert prep['passed']
assert json.loads((root/'evidence/upgrade-recovery-r128-resume/result.json').read_text())['passed']
assert json.loads((root/'evidence/reconcile-handover-r124/result.json').read_text())['passed']
business=json.loads((root/'evidence/business-vacu-r116/result.json').read_text())
out=root/'evidence/switch-populated-target-r128';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]};key='move:4:-2147483648:49:51';ports={1:18732,3:18734,49:18749,51:18751}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=600000 -c lock_timeout=2000 -c citus.override_table_visibility=false',application_name='r128-switch-migration');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
def retry(n,s,args=(),budget=900):
 deadline=time.monotonic()+budget
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014','08006'):raise
   assert time.monotonic()<deadline,'original operation remains pending; preserve replicas and UUIDs';time.sleep(5)
try:
 r['cli_attempts']=[];deadline=time.monotonic()+1800
 while True:
  command=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py','--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres','--psql','/work/pg-install/bin/psql','--timeout','600','switch-replica','--operation-key',key]
  r['inflight_command']=command;save()
  at=time.time();p=subprocess.run(command,env=dict(os.environ,PGPASSFILE=str(root/'pgpass')),capture_output=True,text=True,timeout=660)
  label='cli-switch-'+str(len(r['cli_attempts'])+1);(out/(label+'.log')).write_text(p.stdout+p.stderr)
  r['cli_attempts'].append({'command':command,'code':p.returncode,'seconds':time.time()-at,'log':label+'.log'});save()
  if p.returncode==0:
   result=json.loads(p.stdout.splitlines()[0]);assert result['stage']=='route_committed' and result['detail']['operation_key']==key;break
  assert time.monotonic()<deadline,'CLI switch remains pending; source and original request retained';time.sleep(5)
 r['switched']=result  # The actual CLI reply already confirmed this stage; one exact retry follows.
 r['changes']=sql(1,'SELECT group_id,change_action,change_id FROM partdist.scale_operation_change WHERE operation_key=%s ORDER BY group_id,change_action',(key,))
 r['retry']=retry(1,'SELECT * FROM shardpg.switch_replica_move(%s)',(key,));assert r['retry'][0][0]=='route_committed'
 assert sql(1,'SELECT group_id,change_action,change_id FROM partdist.scale_operation_change WHERE operation_key=%s ORDER BY group_id,change_action',(key,))==r['changes']
 r['membership']={n:sql(n,'SELECT partdist.pg_raft_membership_status(102012)')[0][0] for n in (3,49,51)}
 assert all(m['committed_voters']==[3,51] and m['learners']==[] and m['phase']=='stable' for m in r['membership'].values())
 assert not r['membership'][49]['local_voter']
 r['source_storage']=sql(49,'SELECT local_oid,relfilenode,EXISTS(SELECT 1 FROM pg_class c WHERE c.oid=i.local_oid) FROM partdist.shard_identity i WHERE global_shard_id=102012')
 assert len(r['source_storage'])==1 and r['source_storage'][0][2]
 leader=next(n for n in (3,51) if r['membership'][n]['role']=='leader')
 r['replica_proof']=retry(leader,'SELECT partdist.pg_raft_group_verify_replicas(102012)')[0][0]
 if leader!=51:
  r['transfer']=sql(leader,'SELECT partdist.pg_raft_group_transfer_leader(102012,51,90000)')[0][0]
 deadline=time.monotonic()+600
 while True:
  m=sql(51,'SELECT partdist.pg_raft_membership_status(102012)')[0][0]
  route=sql(1,'SELECT primary_node,primary_term FROM partdist.partition_map WHERE partition_id=102012')[0]
  if m['role']=='leader' and m['last_applied']==m['journal_commit_index']==m['last_log_index'] and route==(51,m['current_term']):break
  assert time.monotonic()<deadline,'verified target leader transfer not complete';time.sleep(4)
 if leader!=51:
  r['target_leader_proof']=retry(51,'SELECT partdist.pg_raft_group_verify_replicas(102012)')[0][0]
  r['route']=retry(1,'SELECT * FROM shardpg.sync_replica_route(102012)')
 else:r['target_leader_proof']=r['replica_proof']  # No intervening change warrants a second identical verification.
 r['target_business']=sql(51,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_102012 WHERE id=%s',(business['chosen']['102012'],))
 assert r['target_business']==[(business['chosen']['102012'],256,business['payload_checksums']['102012'])]
 r['prepared']={n:sql(n,'SELECT gid FROM pg_prepared_xacts') for n in ports};assert all(not p for p in r['prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
