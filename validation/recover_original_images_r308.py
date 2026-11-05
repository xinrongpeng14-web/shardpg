"""Recover original 114689/102013 physical terminal through ordinary Raft,
verify original nonempty page images/CLOG, resume a previously disabled voter
from authenticated history, and reconcile warnings only with all-voter proof.
No business write is repeated and no checkpoint or metadata row is edited.
"""
import hashlib,json,pathlib,socket,struct,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r307/result.json').read_text())['passed']
out=root/'evidence/original-image-recovery-r308';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]};cs={};ports={3:18734,47:18747,51:18751};oids={3:26233,47:27054,51:18496}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  if n not in cs or cs[n].closed:
   cs[n]=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r308-original-image-recovery');cs[n].autocommit=True
  with cs[n].cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:x['seconds']=time.time()-x['at'];save()
def read_retry(n,s,args=(),budget=600):
 end=time.monotonic()+budget
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if time.monotonic()>end or not(e.pgcode in ('55P03','57014','55000') or 'beyond its verified boundary' in str(e)):raise
   time.sleep(3)
def leader():
 end=time.monotonic()+900
 while True:
  statuses={n:sql(n,"SELECT state,partdist.pg_raft_group_service_ready(102013) FROM partdist.pg_raft_group_status() WHERE group_id=102013")[0] for n in ports}
  active=[n for n,(role,ready) in statuses.items() if role=='leader' and ready]
  if len(active)==1:return active[0]
  assert time.monotonic()<end,('no recovered current leader',statuses);time.sleep(5)
def exact_markers(n):
 rows=read_retry(n,"SELECT plsn,info,record_hex FROM partdist.pg_raft_group_committed_writer_records(102013,0,partdist.pg_raft_group_committed_plsn(102013),1407374883678733) WHERE flags=2 ORDER BY plsn")
 found=[]
 for plsn,info,body in rows:
  b=bytes.fromhex(body);sts,cts,ns,flags=struct.unpack_from('<QQII',b)
  if flags&1 and len(b)>=28+4*ns:
   sxid=struct.unpack_from('<I',b,24+4*ns)[0]
   if info&112==0 and sxid==65536 and sts==3400008 and cts==3400009 and flags&12==12:found.append(plsn)
 return sorted(set(found))
def image_proof(n):
 end=time.monotonic()+600
 while True:
  boundary=read_retry(n,'SELECT partdist.pg_raft_group_committed_plsn(102013)')[0][0]
  try:return sql(n,'SELECT partdist.shard_log_image_status(%s::oid,%s)',(oids[n],boundary))[0][0]
  except psycopg2.Error as e:
   if time.monotonic()>end or not(e.pgcode in ('55P03','57014','55000') or 'beyond its verified boundary' in str(e)):raise
   time.sleep(3)
try:
 r['warnings_before']={n:(hashlib.sha256(p.read_bytes()).hexdigest() if p.exists() else None) for n,oid in oids.items() for p in [root/f'node{n}/pg_parwal/{oid}/diverged']};save()
 # Normal background reconciliation may already have archived a warning.
 # The same complete product proof is still required below; no marker is edited.
 for n in ports:
  assert read_retry(n,'SELECT * FROM partdist.dtx_peek(102012,114689)')==[(1,3400009)]
  assert read_retry(n,'SELECT * FROM partdist.dtx_peek(102012,139265)')==[(2,0)]
  assert sql(n,'SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)')==[(0,0,0)]
 l=leader();r['original_markers_before']=exact_markers(l);save()
 # A recovery command cannot be embedded into a business transaction.
 sql(l,'BEGIN')
 try:
  sql(l,'SELECT partdist.repair_branch_terminal(102013,65536,3400008)');raise AssertionError('transaction block accepted')
 except psycopg2.Error as e:assert e.pgcode=='25001';r['repair_transaction_rejected']=True;save()
 finally:sql(l,'ROLLBACK')
 # Wrong STS must not create a new decision or guess a terminal.
 try:sql(l,'SELECT partdist.repair_branch_terminal(102013,65536,3400007)');raise AssertionError('wrong original STS accepted')
 except psycopg2.Error as e:assert e.pgcode=='55000';r['wrong_sts_rejected']=True;save()
 assert exact_markers(l)==r['original_markers_before']
 # A reply lost after the append is retried with the same branch identity.
 end=time.monotonic()+900
 while True:
  l=leader()
  try:
   result=sql(l,'SELECT partdist.repair_branch_terminal(102013,65536,3400008)')[0][0]
   assert result['state'] in ('original_terminal_replicated','original_terminal_already_verified')
   assert result['physical_writer']==1407374883678733 and result['verdict']==1 and result['commit_ts']==3400009
   r['repair']=result;save();break
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014','08006') or time.monotonic()>end:raise
   time.sleep(5)
 fixed=exact_markers(l);assert fixed; r['correct_original_markers']=fixed;save()
 again=sql(l,'SELECT partdist.repair_branch_terminal(102013,65536,3400008)')[0][0]
 assert again['state']=='original_terminal_already_verified' and exact_markers(l)==fixed
 r['same_request_no_duplicate_terminal']=True;save()
 r['images']={}
 for n in (47,3,51):
  proof=image_proof(n);assert proof['format']=='retained_full_images_v2' and proof['physical_images_verified'] and not proof['warning_archival_authorized']
  r['images'][n]=proof;save()
 # The disabled voter is resumed only through the new product verifier.
 state=sql(51,'SELECT * FROM partdist.replay_status() WHERE shard=18496')[0];r['resume_before']=state;save()
 resume_leader=leader();r['resume_followup_leader']=resume_leader;save()
 # r298 already tested both rejection and successful resume. A normal
 # restart may elect this recovered node; a primary must not be armed as a
 # follower. The production recovery proof below handles its actual role.
 if not state[1] and resume_leader!=51:
  sql(51,'SET shardpg.test_replica_observation_fault=1')
  try:
   read_retry(51,'SELECT partdist.pg_raft_group_resume_verified_replay(102013)',budget=240)
   raise AssertionError('corrupt physical evidence enabled replay')
  except psycopg2.Error as e:assert e.pgcode=='XX001';r['resume_mismatch_rejected']=True;save()
  finally:sql(51,'SET shardpg.test_replica_observation_fault=0')
  after=sql(51,'SELECT * FROM partdist.replay_status() WHERE shard=18496')[0]
  assert not after[1] and after[6]==state[6]
  result=read_retry(51,'SELECT partdist.pg_raft_group_resume_verified_replay(102013)')[0][0]
  assert result['state']=='replay_resumed_verified_images' and result['checkpoint_preserved']==state[6] and not result['source_cleanup_allowed']
  r['resume']=result;save()
  assert sql(51,'SELECT partdist.pg_raft_group_resume_verified_replay(102013)')[0][0]['state']=='replay_already_enabled'
 r['recovered_follower']=read_retry(51,'SELECT partdist.pg_raft_group_local_recovery_status(102013)')[0][0];save()
 assert r['recovered_follower']['local_recovery_verified']
 # Every warning is removed by the product's full all-voter comparison and
 # durable archival, never by deleting a marker in this test.
 r['reconciliations']={}
 for n in (47,3,51):
  result=read_retry(n,'SELECT partdist.pg_raft_group_reconcile_handover_warning(102013)')[0][0]
  assert result['state'] in ('warning_reconciled','no_warning');r['reconciliations'][n]=result;save()
 for n,oid in oids.items():
  assert sql(n,'SELECT partdist.shard_divergence(%s::oid)',(oid,))==[(None,)]
  assert sql(n,'SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)')==[(0,0,0)]
  assert sql(n,'SELECT * FROM partdist.dtx_peek(102012,114689)')==[(1,3400009)]
  archives=[str(p.relative_to(root)) for p in (root/f'node{n}/pg_parwal/{oid}').iterdir() if 'reconcil' in p.name or 'diverged' in p.name]
  r.setdefault('warning_archives',{})[n]=archives;save()
 l=leader();r['voters_verified']=read_retry(l,'SELECT partdist.pg_raft_group_verify_replicas(102013)')[0][0]
 assert r['voters_verified']['state']=='voting_replicas_verified' and r['voters_verified']['committed_voters']==[3,47,51]
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-220000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
finally:
 for c in cs.values():c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
