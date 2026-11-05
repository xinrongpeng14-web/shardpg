"""Real product learner invitation/storage and targeted physical baseline through integrated local capture. Source has prior completed membership transfer; no business migration/cleanup claim."""
import json,pathlib,socket,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-local-capture-r71/result.json').read_text())['passed']
out=root/'evidence/learner49-capture-r71';out.mkdir(exist_ok=False)
r={'scope':__doc__,'request':str(uuid.uuid4()),'calls':[]};gid=102012;src=3;dst=49;ports={1:18732,2:18733,3:18734,49:18749}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def query(n,s,args=()):
 item={'node':n,'sql':s,'args':args};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=120000 -c lock_timeout=2000 -c citus.override_table_visibility=false',application_name='r71-learner49');c.autocommit=True
  with c.cursor() as q:
   q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:
  if c:c.close()
  save()
def retry(n,s,args):
 deadline=time.monotonic()+300
 while True:
  try:return query(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in ('55P03','57014'):raise
   assert time.monotonic()<deadline,'retry deadline';time.sleep(2)
try:
 r['before']=query(src,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0]
 assert r['before']['committed_voters']==[3] and r['before']['role']=='leader'
 r['invite']=retry(src,'SELECT partdist.pg_raft_group_add_learner(%s,%s,%s::uuid)',(gid,dst,r['request']))[0][0];assert r['invite']>0
 assert query(src,'SELECT partdist.pg_raft_group_add_learner(%s,%s,%s::uuid)',(gid,dst,r['request']))[0][0]==r['invite']
 r['after_invite']=query(src,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0];assert r['after_invite']['committed_voters']==[3] and r['after_invite']['learners']==[49]
 # Local extension definitions only; no data/routing rows or business bypass.
 for name in ['learner_storage.sql','learner_baseline.sql']:
  query(dst,'BEGIN; SET LOCAL citus.enable_ddl_propagation=off; '+(pathlib.Path('/source/pg-partdist-src/sql')/name).read_text()+'\nCOMMIT;')
 r['storage']=retry(dst,'SELECT partdist.prepare_learner_storage(%s,%s,%s::uuid)',(gid,src,r['request']))[0][0]
 assert not r['storage']['voting']
 r['storage_retry']=query(dst,'SELECT partdist.prepare_learner_storage(%s,%s,%s::uuid)',(gid,src,r['request']))[0][0];assert r['storage_retry']['local_oid']==r['storage']['local_oid'] and r['storage_retry']['already_prepared']
 r['baseline_first']=retry(src,'SELECT partdist.pg_raft_group_prepare_learner_baseline(%s,%s,%s::uuid)',(gid,dst,r['request']))[0][0]
 r['baseline_verified']=retry(src,'SELECT partdist.pg_raft_group_prepare_learner_baseline(%s,%s,%s::uuid)',(gid,dst,r['request']))[0][0];assert r['baseline_verified']['state']=='baseline_committed'
 r['import']=retry(dst,'SELECT partdist.pg_raft_group_import_learner(%s,%s,%s::uuid)',(gid,src,r['request']))[0][0]
 r['restore']=retry(dst,'SELECT partdist.restore_learner_baseline(%s,%s,%s::uuid,90000)',(gid,src,r['request']))[0][0]
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out),'request':r['request']}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-150000:])
 raise
