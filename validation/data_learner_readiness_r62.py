"""Real fixed-prefix ACK and physical learner readiness; no voter or route changes."""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-learner-readiness-r62/result.json').read_text())['passed']
out=root/'evidence/data-learner-readiness-r62';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]};gid=102012

def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,query,args=(),auto=True):
 c=psycopg2.connect(host='127.0.0.1',port=18731+n,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=60000 -c lock_timeout=1000',application_name='r62-readiness-verifier');c.autocommit=auto;item={'node':n,'sql':query,'args':args};start=time.monotonic()
 try:
  with c.cursor() as q:q.execute(query,args);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:c.close();item['seconds']=time.monotonic()-start;r['calls'].append(item);save()
def membership(n):return sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0]
def verify():
 end=time.monotonic()+150
 while True:
  try:return sql(2,'SELECT partdist.pg_raft_group_verify_learner(%s,%s)',(gid,3))[0][0]
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014') or time.monotonic()>=end:raise
   time.sleep(3)
try:
 r['before']={n:membership(n) for n in (2,3)}
 r['receipt_hash']=hashlib.sha256((root/f'node3/pg_raft_learner_baseline.{gid}').read_bytes()).hexdigest()
 r['first']=verify();assert r['first']['state']=='learner_verified' and not r['first']['voting_granted']
 r['repeat']=verify();assert r['repeat']['state']=='learner_verified'
 m=membership(2)
 for label,n,q,a,auto,code in [
  ('explicit_transaction',2,'SELECT partdist.pg_raft_group_verify_learner(%s,%s)',(gid,3),False,'25001'),
  ('wrong_target',2,'SELECT partdist.pg_raft_group_verify_learner(%s,%s)',(gid,49),True,'55000'),
  ('wrong_term',3,'SELECT partdist.pg_raft_group_learner_readiness(%s,%s,%s,%s,%s,%s,%s)',(gid,2,m['current_term']+1,m['journal_commit_index'],m['current_term'],m['config_index'],m['config_term']),True,'55000')]:
  try:sql(n,q,a,auto);raise AssertionError(label+' unexpectedly accepted')
  except psycopg2.Error as e:assert e.pgcode==code,(label,e.pgcode)
 r['after']={n:membership(n) for n in (2,3)}
 for n,m in r['after'].items():
  assert m['committed_voters']==[2] and m['learners']==[3] and m['config_index']==11
  assert m['local_voter']==(n==2) and m['role']==('leader' if n==2 else 'follower')
  assert m['journal_commit_index']==m['last_applied']==m['last_log_index']
 assert r['after'][3]['leader_node']==2
 assert hashlib.sha256((root/f'node3/pg_raft_learner_baseline.{gid}').read_bytes()).hexdigest()==r['receipt_hash']
 r['physical']=sql(3,"SELECT partdist.shard_baseline_status(26300),partdist.replay_mapping_status(26300)")
 r['prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in (1,2,3)}
 assert all(x==('on',0) for x in r['prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'first':r['first'],'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in (1,2,3):(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-120000:])
 raise
