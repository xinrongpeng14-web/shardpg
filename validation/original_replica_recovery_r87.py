"""Recover the actual original placement after demotion using committed request/FULL/END; retain RLI, configuration and other shards. No business migration claim."""
import pathlib,json,socket,time,uuid,hashlib
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-original-recovery-r87/result.json').read_text())['passed']
out=root/'evidence/original-replica-recovery-r87';out.mkdir(exist_ok=False);ports={1:18732,2:18733,3:18734,49:18749}
r={'scope':__doc__,'request':json.loads((root/'evidence/original-replica-recovery-r85/result.json').read_text())['request'],'group':102013,'original':3,'source':49,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=(),auto=True):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=120000 -c lock_timeout=2000',application_name='r87-original-recovery');c.autocommit=auto
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:
  if c:c.close()
  x['seconds']=time.time()-x['at'];save()
def retry(n,s,args=(),allowed=('55000','55P03','57014')):
 end=time.monotonic()+300
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in allowed:raise
  assert time.monotonic()<end,'stage did not converge: '+s;time.sleep(2)
def members():return {n:sql(n,'SELECT partdist.pg_raft_membership_status(102013)')[0][0] for n in (3,49)}
def snapshot():return {n:sql(n,'SELECT global_shard_id,local_oid,relfilenode FROM partdist.shard_identity ORDER BY 1') for n in (2,3,49)}
def expect_error(n,s,args,codes,auto=True):
 try:sql(n,s,args,auto)
 except psycopg2.Error as e:assert e.pgcode in codes;return e.pgcode
 raise AssertionError('unsafe request succeeded')
try:
 r['before']=members();r['identities_before']=snapshot();r['rli_before']=sql(3,'SELECT partdist.pg_raft_local_incarnation_status(102013)')
 # If startup elected the original voter, exercise the real existing transfer
 # API. Its ordinary RequestVote must still satisfy durable quorum rules.
 if r['before'][3]['role']=='leader':
  r['transfer']=sql(3,'SELECT partdist.pg_raft_group_transfer_leader(102013,49,30000)')
 end=time.monotonic()+240
 while True:
  r['leader_observation']=members();save()
  if r['leader_observation'][49]['role']=='leader' and r['leader_observation'][3]['role']=='follower' and all(v['last_applied']==v['last_log_index']==v['journal_commit_index'] for v in r['leader_observation'].values()):break
  assert time.monotonic()<end,'leader transfer did not converge';time.sleep(3)
 r['transaction_guard']=expect_error(49,'SELECT partdist.pg_raft_group_prepare_original_baseline(102013,3,%s::uuid)',(r['request'],),('25001',),False)
 r['wrong_original']=expect_error(49,'SELECT partdist.pg_raft_group_prepare_original_baseline(102013,2,%s::uuid)',(r['request'],),('55000',))
 end=time.monotonic()+300
 while True:
  p=retry(49,'SELECT partdist.pg_raft_group_prepare_original_baseline(102013,3,%s::uuid)',(r['request'],))[0][0];r['prepared']=p;save()
  if p['state']=='baseline_committed':break
  assert time.monotonic()<end,'baseline not committed';time.sleep(2)
 r['restored']=retry(3,'SELECT partdist.restore_original_replica(102013,%s::uuid,90000)',(r['request'],))[0][0]
 assert r['restored']['state']=='original_replica_baseline_restored' and not r['restored']['membership_changed']
 r['repeat_restore']=retry(3,'SELECT partdist.restore_original_replica(102013,%s::uuid,90000)',(r['request'],))[0][0]
 assert r['repeat_restore']['baseline_plan']==r['restored']['baseline_plan']
 r['proof']=retry(49,'SELECT partdist.pg_raft_group_verify_replicas(102013)')[0][0]
 assert r['proof']['state']=='voting_replicas_verified' and r['proof']['config_index']==106 and r['proof']['committed_voters']==[3,49]
 r['rli_after']=sql(3,'SELECT partdist.pg_raft_local_incarnation_status(102013)');assert r['rli_before']==r['rli_after']
 r['identities_after']=snapshot();assert r['identities_before']==r['identities_after']
 r['uuid_collision']=expect_error(49,'SELECT partdist.pg_raft_group_prepare_original_baseline(102013,3,%s::uuid)',(str(uuid.uuid4()),),('23505',))
 r['after']=members();assert all(v['config_index']==106 and v['committed_voters']==[3,49] and v['learners']==[] for v in r['after'].values())
 r['vacu_prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports};assert all(x==('on',0) for x in r['vacu_prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-180000:])
 raise
