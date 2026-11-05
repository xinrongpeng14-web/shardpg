"""Product learner preparation of a nonempty business shard, exact retry and controlled target restart. Input transaction had a lost COMMIT response; its durable COMMIT and data were independently resolved before this test. No cleanup claim."""
import hashlib,json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
business=json.loads((root/'evidence/business-vacu-r116/result.json').read_text());assert json.loads((root/'evidence/outcome-r116-before-r117/result.json').read_text())['outcome']=='durable_commit'
out=root/'evidence/prepare-business-migration-r117';out.mkdir(exist_ok=False)
assert json.loads((root/'evidence/upgrade-recovery-r117-r2/result.json').read_text())['passed']
r={'scope':__doc__,'calls':[],'restarts':[]};stopped=False
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port={1:18732,3:18734,49:18749,51:18751}[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=600000 -c lock_timeout=2000',application_name='r117-business-migration');c.autocommit=True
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
   result=sql(1,'SELECT * FROM shardpg.prepare_replica_move(%s,%s,%s,%s,%s)',('102013','127.0.0.1',18749,'127.0.0.1',18751))
   assert result and len(result)==1
   if result[0][0]!='baseline_pending':return result[0]
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014','08006'):raise
  assert time.monotonic()<deadline,'product preparation did not converge; original requests and copies retained'
  time.sleep(5)
try:
 r['original_intent']=sql(1,"SELECT to_jsonb(i) FROM partdist.replica_move_intent i WHERE operation_key='move:4:0:49:51' AND group_id=102013")[0][0]
 assert r['original_intent']['invitation']=='72ba70df-7ab8-4a56-93ec-1a15096167f0'
 r['target_before']=sql(51,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')
 r['route']=sql(1,'SELECT primary_node FROM partdist.partition_map WHERE partition_id=102013')
 leader=r['route'][0][0];assert leader in (3,49), 'baseline requires the current legitimate leader'
 r['business_before']=sql(leader,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_102013 WHERE id=%s',(business['chosen']['102013'],))
 assert r['business_before']==[(business['chosen']['102013'],256,business['payload_checksums']['102013'])]
 assert leader==r['original_intent']['source_leader'],'original baseline source must be current leader; never rebind implicitly'
 r['prepared']=prepare();assert r['prepared'][0]=='await_target_restart'
 r['retry_before_restart']=prepare();assert r['retry_before_restart'][0]=='await_target_restart'
 r['target_learner']=sql(51,'SELECT partdist.pg_raft_membership_status(102013)')[0][0]
 assert not r['target_learner']['local_voter'] and 51 in r['target_learner']['learners']
 receipt=root/'node51/pg_raft_learner_baseline.102013';r['receipt_hash']=hashlib.sha256(receipt.read_bytes()).hexdigest()
 ctl('stop');ctl('start')
 r['resumed']=prepare();assert r['resumed'][0]=='learner_ready'
 assert hashlib.sha256(receipt.read_bytes()).hexdigest()==r['receipt_hash']
 r['retry_after_restart']=prepare();assert r['retry_after_restart'][0]=='learner_ready'
 r['target_after']=sql(51,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')
 assert all(x in r['target_after'] for x in r['target_before']), 'existing target shard identities changed'
 r['physical_after']=sql(51,'SELECT partdist.replica_physical_status(102013)')[0][0]
 assert r['physical_after']['physical_ready'] and not r['physical_after']['recovery_proof']['local_voter']
 r['source_preserved']=sql(leader,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_102013 WHERE id=%s',(business['chosen']['102013'],))
 assert r['source_preserved']==r['business_before']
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
