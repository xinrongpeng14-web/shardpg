"""Second real data group replica on an already populated replica host: invitation, baseline, admission, JOINT/FINAL, routing and all-voter proof. Fences remain; no business migration claim."""
import json,pathlib,socket,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-shard-namespace-r82/result.json').read_text())['passed']
out=root/'evidence/second-group-join-r82';out.mkdir(exist_ok=False);ports={1:18732,2:18733,3:18734,49:18749};r=json.loads((root/'evidence/second-group-join-r80/result.json').read_text());assert r['joint']==105 and r['final']==106 and 'allocated empty physical shard' in r['error'];r['previous_failure']=r.pop('error');r['continued_from']='second-group-join-r80'
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def query(n,s,args=(),auto=True):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=120000 -c lock_timeout=2000',application_name='r80-join');c.autocommit=auto
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
gid=102013;src=3;dst=49
assert r['group_id']==gid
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
 # Verify the original initial-placement C recovery path with a fixed search
 # path that hid physical tables in the first failing route statement.
 r['fixed_namespace_primary']=query(2,"SELECT partdist.replica_route_evidence(102010)")[0][0];assert r['fixed_namespace_primary']['payload']['primary_node']==2
 current={n:member(n) for n in (src,dst)};leaders=[n for n,v in current.items() if v['role']=='leader'];assert len(leaders)==1
 leader=leaders[0];assert all(v['config_index']==106 and v['committed_voters']==[3,49] and v['learners']==[] for v in current.values())
 r['recovered_proof']=retry(leader,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(gid,))[0][0];assert r['recovered_proof']['state']=='voting_replicas_verified'
 r['route_retry']=retry(1,'SELECT * FROM shardpg.sync_replica_route(%s)',(gid,))
 r['repeat_final']=query(leader,'SELECT partdist.pg_raft_group_finalize(%s,%s::uuid)',(gid,r['promotion']))[0][0];assert r['repeat_final']==r['final']
 r['other_after']=query(dst,'SELECT global_shard_id,local_oid,relfilenode FROM partdist.shard_identity WHERE global_shard_id<>%s ORDER BY 1',(gid,));assert r['other_before']==r['other_after']
 r['vacu_prepared']={n:query(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports};assert all(v==('on',0) for v in r['vacu_prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-180000:])
 raise
