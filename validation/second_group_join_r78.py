"""Second real data group replica on an already populated replica host: invitation, baseline, admission, JOINT/FINAL, routing and all-voter proof. Fences remain; no business migration claim."""
import json,pathlib,socket,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-voter-proof-r78/result.json').read_text())['passed']
out=root/'evidence/second-group-join-r78';out.mkdir(exist_ok=False);ports={1:18732,2:18733,3:18734,49:18749};r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def query(n,s,args=(),auto=True):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=60000 -c lock_timeout=2000',application_name='r78-voter-proof');c.autocommit=auto
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
gid=102013;src=3;dst=49
r.update(group_id=gid,invitation=str(uuid.uuid4()),promotion=str(uuid.uuid4()))
def retry(n,s,a):
 deadline=time.monotonic()+240
 while True:
  try:return query(n,s,a)
  except psycopg2.Error as e:
   if e.pgcode not in ('55P03','55000','57014'):raise
   assert time.monotonic()<deadline,'stage did not converge: '+s;time.sleep(3)
def member(n):return query(n,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0]
def converge(old,new,learners,index):
 deadline=time.monotonic()+240
 while True:
  m={n:member(n) for n in (src,dst)};r['observations']=m;save()
  if all(x and x['committed_voters']==old and x['committed_new_voters']==new and x['learners']==learners and x['config_index']==index and x['last_applied']==x['journal_commit_index']==x['last_log_index'] for x in m.values()):return
  assert time.monotonic()<deadline,'configuration/apply did not converge';time.sleep(3)
try:
 r['before']=member(src);assert r['before']['role']=='leader' and r['before']['committed_voters']==[3] and r['before']['learners']==[]
 r['other_before']=query(dst,'SELECT global_shard_id,local_oid,relfilenode FROM partdist.shard_identity WHERE global_shard_id<>%s ORDER BY 1',(gid,));assert any(x[0]==102012 for x in r['other_before'])
 r['invite_index']=retry(src,'SELECT partdist.pg_raft_group_add_learner(%s,%s,%s::uuid)',(gid,dst,r['invitation']))[0][0];assert r['invite_index']>0
 r['storage']=retry(dst,'SELECT partdist.prepare_learner_storage(%s,%s,%s::uuid)',(gid,src,r['invitation']))[0][0]
 r['baseline_first']=retry(src,'SELECT partdist.pg_raft_group_prepare_learner_baseline(%s,%s,%s::uuid)',(gid,dst,r['invitation']))[0][0]
 r['baseline']=retry(src,'SELECT partdist.pg_raft_group_prepare_learner_baseline(%s,%s,%s::uuid)',(gid,dst,r['invitation']))[0][0];assert r['baseline']['state']=='baseline_committed'
 r['import']=retry(dst,'SELECT partdist.pg_raft_group_import_learner(%s,%s,%s::uuid)',(gid,src,r['invitation']))[0][0]
 r['restore']=retry(dst,'SELECT partdist.restore_learner_baseline(%s,%s,%s::uuid,90000)',(gid,src,r['invitation']))[0][0]
 r['admission']=retry(dst,'SELECT partdist.pg_raft_group_admit_learner(%s,%s,%s::uuid)',(gid,src,r['invitation']))[0][0];assert r['admission']['state']=='learner_admitted'
 converge([3],[],[49],r['invite_index'])
 r['joint']=retry(src,'SELECT partdist.pg_raft_group_promote_learner(%s,%s,%s::uuid)',(gid,dst,r['promotion']))[0][0];assert r['joint']>0
 converge([3],[3,49],[],r['joint'])
 r['final']=retry(src,'SELECT partdist.pg_raft_group_finalize(%s,%s::uuid)',(gid,r['promotion']))[0][0];assert r['final']>r['joint']
 converge([3,49],[],[],r['final'])
 r['proof']=retry(src,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(gid,))[0][0];assert r['proof']['state']=='voting_replicas_verified'
 r['route']=query(1,'SELECT * FROM shardpg.sync_replica_route(%s)',(gid,))
 r['repeat_final']=query(src,'SELECT partdist.pg_raft_group_finalize(%s,%s::uuid)',(gid,r['promotion']))[0][0];assert r['repeat_final']==r['final']
 r['other_after']=query(dst,'SELECT global_shard_id,local_oid,relfilenode FROM partdist.shard_identity WHERE global_shard_id<>%s ORDER BY 1',(gid,));assert r['other_before']==r['other_after']
 r['vacu_prepared']={n:query(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports};assert all(v==('on',0) for v in r['vacu_prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-180000:])
 raise
