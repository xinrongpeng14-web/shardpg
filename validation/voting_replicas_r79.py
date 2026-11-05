"""Actual all-voter physical proof after FINAL: exact roles, standalone guard, retry, and removed-source exclusion. No cleanup authority."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-mapping-history-r79/result.json').read_text())['passed']
out=root/'evidence/voting-replicas-r79';out.mkdir(exist_ok=False);ports={1:18732,2:18733,3:18734,49:18749};r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def query(n,s,args=(),auto=True):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=60000 -c lock_timeout=2000',application_name='r79-voter-proof');c.autocommit=auto
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
def leader():
 m={n:query(n,'SELECT partdist.pg_raft_membership_status(102012)')[0][0] for n in (2,3,49)}
 v=[n for n,x in m.items() if x['role']=='leader'];assert len(v)==1
 assert all(x['committed_voters']==[3,49] and x['config_index']==198 for x in m.values());r['states']=m;save();return v[0]
try:
 n=leader()
 try:query(n,'SELECT partdist.pg_raft_group_verify_replicas(102012)',auto=False);raise AssertionError('explicit transaction accepted')
 except psycopg2.Error as e:assert e.pgcode=='25001'
 deadline=time.monotonic()+240
 while True:
  n=leader()
  try:r['proof']=query(n,'SELECT partdist.pg_raft_group_verify_replicas(102012)')[0][0];break
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014'):raise
  assert time.monotonic()<deadline,'all-voter physical verification did not converge';time.sleep(3)
 p=r['proof'];assert p['state']=='voting_replicas_verified' and p['source_cleanup_allowed'] is False and p['local_node']==n and p['committed_voters']==[3,49]
 assert p['verified_commit_index']==p['last_log_index']==p['journal_commit_index']==p['last_applied']
 r['repeat']=query(n,'SELECT partdist.pg_raft_group_verify_replicas(102012)')[0][0];assert r['repeat']==p
 try:query(n,'SELECT partdist.pg_raft_group_verify_learner(102012,%s)',(3 if n==49 else 49,));raise AssertionError('voter accepted as learner')
 except psycopg2.Error as e:assert e.pgcode=='55000'
 try:query(2,'SELECT partdist.pg_raft_group_verify_replicas(102012)');raise AssertionError('removed replica accepted as leader')
 except psycopg2.Error as e:assert e.pgcode=='55000'
 r['route']=query(1,'SELECT * FROM shardpg.sync_replica_route(102012)')
 r['vacu_prepared']={n:query(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports};assert all(v==('on',0) for v in r['vacu_prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-180000:])
 raise
