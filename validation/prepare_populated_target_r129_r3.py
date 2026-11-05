"""Actual CLI learner preparation onto node51 already hosting business group102013; preserve its data through a normal target restart. Group102012 uses the existing VACU-committed business row. No source cleanup claim in this test."""
import hashlib,json,os,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
business=json.loads((root/'evidence/business-vacu-r116/result.json').read_text());assert json.loads((root/'evidence/outcome-r116-before-r117/result.json').read_text())['outcome']=='durable_commit'
assert json.loads((root/'evidence/learner-admission-verify-r129/result.json').read_text())['passed']
assert json.loads((root/'evidence/prepare-populated-target-r128/result.json').read_text()).get('error')
assert json.loads((root/'evidence/prepare-populated-target-r129/result.json').read_text()).get('error')
assert json.loads((root/'evidence/prepare-populated-target-r129-r2/result.json').read_text()).get('error')
out=root/'evidence/prepare-populated-target-r129-r3';out.mkdir(exist_ok=False)
assert json.loads((root/'evidence/cleanup-business-migration-r128-resume/result.json').read_text())['passed']
r={'scope':__doc__,'calls':[],'restarts':[]};stopped=False
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port={1:18732,3:18734,49:18749,51:18751}[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=600000 -c lock_timeout=2000',application_name='r129-populated-target');c.autocommit=True
  with c.cursor() as q:
   q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
def ctl(action):
 global stopped
 args=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),'/work/pg-install/bin/pg_ctl','-D',str(root/'node51'),'-w','-t','60']
 args+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node51/server.log'),'start']
 p=subprocess.run(args,capture_output=True,text=True,timeout=75);(out/(action+'.log')).write_text(p.stdout+p.stderr)
 r['restarts'].append({'action':action,'code':p.returncode});save();assert p.returncode==0
 stopped=action=='stop'
def prepare():
 deadline=time.monotonic()+1800
 while True:
  try:
   command=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py','--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres','--psql','/work/pg-install/bin/psql','--timeout','600','prepare-replica','--shard','102012','--from-host','127.0.0.1','--from-port','18749','--to-host','127.0.0.1','--to-port','18751']
   r['inflight_command']=command;save()
   at=time.time();p=subprocess.run(command,env=dict(os.environ,PGPASSFILE=str(root/'pgpass')),capture_output=True,text=True,timeout=660)
   label='cli-prepare-'+str(len(r.setdefault('cli_attempts',[]))+1);(out/(label+'.log')).write_text(p.stdout+p.stderr)
   r['cli_attempts'].append({'command':command,'code':p.returncode,'seconds':time.time()-at,'log':label+'.log'});save()
   if p.returncode in (0,2):
    result=json.loads(p.stdout.splitlines()[0]);assert result['detail']['operation_key']=='move:4:-2147483648:49:51'
    if result['stage']!='baseline_pending':return (result['stage'],result['detail'])
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014','08006'):raise
  assert time.monotonic()<deadline,'product preparation did not converge; original requests and copies retained'
  time.sleep(5)
def target_business():
 # A follower must not bypass its normal business-read fence. Transfer by
 # the real protocol when necessary before checking its existing table.
 deadline=time.monotonic()+900
 while True:
  m={n:sql(n,'SELECT partdist.pg_raft_membership_status(102013)')[0][0] for n in (3,51)}
  leader=next((n for n,x in m.items() if x['role']=='leader'),None)
  try:
   if leader is not None:
    proof=sql(leader,'SELECT partdist.pg_raft_group_verify_replicas(102013)')[0][0]
    if leader!=51:sql(leader,'SELECT partdist.pg_raft_group_transfer_leader(102013,51,90000)')
    else:
     sql(1,'SELECT * FROM shardpg.sync_replica_route(102013)')
     rows=sql(51,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_102013 WHERE id=%s',(business['chosen']['102013'],))
     assert rows==[(business['chosen']['102013'],256,business['payload_checksums']['102013'])]
     return rows
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014','08006') and not (e.pgcode=='0A000' and 'replica' in str(e).lower()) and not (e.pgcode=='P0001' and 'stable committed data leader configuration' in str(e)):raise
  assert time.monotonic()<deadline,'existing target shard is not ready; no bypass of its read fence';time.sleep(5)

try:
 # Restart elected node49. The recorded baseline source remains node3;
 # restore leadership with the actual transfer protocol, never rewrite the
 # origin receipt or the coordinator's immutable migration intent.
 original=sql(1,"SELECT source_leader FROM partdist.replica_move_intent WHERE operation_key='move:4:-2147483648:49:51' AND group_id=102012")[0][0]
 assert original==3
 deadline=time.monotonic()+600
 while True:
  leaders={n:sql(n,'SELECT partdist.pg_raft_membership_status(102012)')[0][0] for n in (3,49)}
  current=next((n for n,m in leaders.items() if m['role']=='leader'),None)
  if current==original:break
  if current is not None:
   try:
    r['source_transfer_proof']=sql(current,'SELECT partdist.pg_raft_group_verify_replicas(102012)')[0][0]
    r['source_transfer']=sql(current,'SELECT partdist.pg_raft_group_transfer_leader(102012,3,90000)')[0][0]
   except psycopg2.Error as e:
    if e.pgcode not in ('55000','55P03','57014','08006'):raise
  assert time.monotonic()<deadline,'original baseline source leadership remains unavailable';time.sleep(5)
 deadline=time.monotonic()+600
 while True:
  m=sql(3,'SELECT partdist.pg_raft_membership_status(102012)')[0][0]
  route=sql(1,'SELECT primary_node,primary_term FROM partdist.partition_map WHERE partition_id=102012')[0]
  if m['role']=='leader' and route==(3,m['current_term']):
   try:
    r['source_route']=sql(1,'SELECT * FROM shardpg.sync_replica_route(102012)');break
   except psycopg2.Error as e:
    if e.pgcode not in ('55000','55P03','57014','08006') and not (e.pgcode=='P0001' and 'stable committed data leader configuration' in str(e)):raise
  assert time.monotonic()<deadline,'leadership transferred but current control route/physical readiness is not confirmed';time.sleep(5)
 r['existing_target_business']=target_business()
 r['target_before']=sql(51,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')
 r['route']=sql(1,'SELECT primary_node FROM partdist.partition_map WHERE partition_id=102012')
 leader=r['route'][0][0];assert leader in (3,49), 'baseline requires the current legitimate leader'
 r['business_before']=sql(leader,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_102012 WHERE id=%s',(business['chosen']['102012'],))
 assert r['business_before']==[(business['chosen']['102012'],256,business['payload_checksums']['102012'])]
 r['prepared']=prepare();assert r['prepared'][0]=='await_target_restart'
 r['original_intent']=sql(1,"SELECT to_jsonb(i) FROM partdist.replica_move_intent i WHERE operation_key='move:4:-2147483648:49:51' AND group_id=102012")[0][0]
 r['retry_before_restart']=prepare();assert r['retry_before_restart'][0]=='await_target_restart'
 r['target_learner']=sql(51,'SELECT partdist.pg_raft_membership_status(102012)')[0][0]
 assert not r['target_learner']['local_voter'] and 51 in r['target_learner']['learners']
 receipt=root/'node51/pg_raft_learner_baseline.102012';r['receipt_hash']=hashlib.sha256(receipt.read_bytes()).hexdigest()
 ctl('stop');ctl('start')
 r['resumed']=prepare();assert r['resumed'][0]=='learner_ready'
 assert hashlib.sha256(receipt.read_bytes()).hexdigest()==r['receipt_hash']
 r['retry_after_restart']=prepare();assert r['retry_after_restart'][0]=='learner_ready'
 r['target_after']=sql(51,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')
 assert all(x in r['target_after'] for x in r['target_before']), 'existing target shard identities changed'
 r['physical_after']=sql(51,'SELECT partdist.replica_physical_status(102012)')[0][0]
 assert r['physical_after']['physical_ready'] and not r['physical_after']['recovery_proof']['local_voter']
 r['source_preserved']=sql(leader,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_102012 WHERE id=%s',(business['chosen']['102012'],))
 assert r['source_preserved']==r['business_before']
 assert target_business()==r['existing_target_business'],'previously hosted business shard changed'
 assert sql(1,"SELECT to_jsonb(i) FROM partdist.replica_move_intent i WHERE operation_key='move:4:-2147483648:49:51' AND group_id=102012")[0][0]==r['original_intent']
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save()
 for n in (1,3,49,51):
  f=root/f'node{n}/server.log'
  with f.open('rb') as h:h.seek(max(0,f.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(h.read())
 raise
finally:
 if stopped:ctl('start')
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
