"""Real retained outcomes on existing business shards, including FORGET,
projection rollback and delayed opposite/identical requests. Requires the
new RDL-bound reader and both replicas' canonical reconstruction before any
decision retry. No original business INSERT or ROLLBACK is repeated.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-outcomes-r137/result.json').read_text())['passed']
out=root/'evidence/outcome-history-r137';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'reconstructed':{},'peeks':{}}
ports={1:18732,2:18733,3:18734,51:18751}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,
    options='-c statement_timeout=180000 -c lock_timeout=3000',application_name='r137-outcome-history');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary or str(e),'detail':e.diag.message_detail,'context':e.diag.context};raise
 finally:
  if c:c.close()
  x['seconds']=time.time()-x['at'];save()
def retry(n,s,args=()):
 deadline=time.monotonic()+300
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in ('55P03','57014','55000','08006') or time.monotonic()>deadline:raise
  time.sleep(3)
def history(n):
 return sql(n,"SELECT e.plsn,d.kind,d.dtxid,d.coord_gsid,d.commit_ts,d.verdict,d.participants FROM partdist.shard_identity i CROSS JOIN LATERAL partdist.pg_raft_group_committed_data(102012,0,partdist.pg_raft_group_committed_plsn(102012)) e CROSS JOIN LATERAL partdist.partwal_read_dtx_record_required(i.local_oid,e.plsn,e.info,e.flags,decode(e.record_hex,'hex')) d WHERE i.global_shard_id=102012 AND d.dtxid=81921 ORDER BY e.plsn")
try:
 for n in ports:
  assert retry(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)")==[('on',0,0,0)]
 for n in (3,51):
  for g in (102012,102013):
   retry(n,'SELECT partdist.dtx_reindex_outcomes(%s,local_oid,partdist.pg_raft_group_committed_plsn(%s)) FROM partdist.shard_identity WHERE global_shard_id=%s',(g,g,g))
  outcome=sql(n,'SELECT to_jsonb(o) FROM partdist.dtx_outcome o WHERE dtxid=81921')[0][0]
  assert outcome=={'dtxid':81921,'coord_gsid':102012,'verdict':1,'commit_ts':2600007,'participants':[102012,102013],'chosen_plsn':644,'decided_plsn':645,'forgotten_plsn':650},outcome
  r['reconstructed'][n]=outcome;r['peeks'][n]=sql(n,'SELECT * FROM partdist.dtx_peek(102012,81921)');assert r['peeks'][n]==[(1,2600007)]
  assert sql(n,'SELECT count(*) FROM partdist.dtx_decision WHERE dtxid=81921')==[(0,)]
  assert sql(n,'SELECT * FROM partdist.dtx_peek(102012,9000000000000000)')==[]
  identity=sql(n,"SELECT jsonb_build_object('cluster_uuid',j->>'cluster_uuid','node_id',%s,'system_identifier',j->>'system_identifier','incarnation',j->>'incarnation') FROM (SELECT partdist.pg_raft_node_identity_status() j) s",(n,))[0][0]
  assert sql(n,'SELECT * FROM partdist.dtx_peek_identity(%s::jsonb,102012,81921)',(json.dumps(identity),))==[(1,2600007)]
  bad=dict(identity,incarnation='00000000-0000-4000-8000-000000000001')
  try:sql(n,'SELECT * FROM partdist.dtx_peek_identity(%s::jsonb,102012,81921)',(json.dumps(bad),));raise AssertionError('wrong identity accepted')
  except psycopg2.Error as e:assert e.pgcode=='55000'
  r.setdefault('history_before',{})[n]=history(n);save()
 assert r['history_before'][3]==r['history_before'][51]
 # Fault injection into rebuildable projection only, inside a transaction
 # that rolls back. Canonical RDL and ParWAL are never edited or truncated.
 c=psycopg2.connect(host='127.0.0.1',port=18734,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000 -c lock_timeout=3000',application_name='r137-outcome-rollback')
 try:
  with c.cursor() as q:
   for command in ('DELETE FROM partdist.dtx_outcome WHERE coord_gsid=102012','DELETE FROM partdist.dtx_outcome_replay WHERE coord_gsid=102012',
    'SELECT partdist.dtx_reindex_outcomes(102012,local_oid,partdist.pg_raft_group_committed_plsn(102012)) FROM partdist.shard_identity WHERE global_shard_id=102012'):
    r.setdefault('rollback_commands',[]).append(command);save();q.execute(command)
   q.execute('SELECT to_jsonb(o) FROM partdist.dtx_outcome o WHERE dtxid=81921');assert q.fetchone()[0]==r['reconstructed'][3]
  c.rollback();r['projection_rollback_completed']=True;save()
 finally:c.close()
 assert sql(3,'SELECT to_jsonb(o) FROM partdist.dtx_outcome o WHERE dtxid=81921')[0][0]==r['reconstructed'][3]
 members={n:retry(n,'SELECT partdist.pg_raft_membership_status(102012)')[0][0] for n in (3,51)}
 leader=next(n for n,m in members.items() if m['role']=='leader');r['leader']=leader
 assert retry(leader,'SELECT partdist.dtx_decide(102012,81921,2,ARRAY[102012,102013]::bigint[],0)')==[(1,)]
 assert retry(leader,'SELECT partdist.dtx_record_commit(102012,81921,ARRAY[102012,102013]::bigint[],2605007)')==[(2600007,)]
 assert retry(leader,'SELECT partdist.dtx_complete_commit(81921)')==[(2600007,)]
 assert retry(leader,'SELECT partdist.dtx_choose_commit(102012,81921,ARRAY[102012,102013]::bigint[])')==[(1,)]
 for n in (3,51):
  assert history(n)==r['history_before'][n]
  assert sql(n,'SELECT count(*) FROM partdist.dtx_decision WHERE dtxid=81921')==[(0,)]
 # Real network inquiry traverses the current routed replica candidates,
 # validating their RNI identity and retaining the original timestamp.
 deadline=time.monotonic()+180
 while True:
  rows=sql(1,'SELECT * FROM partdist.dtx_inquire(102012,81921)')
  if rows==[(1,2600007)]:break
  assert rows==[(None,0)] and time.monotonic()<deadline,rows;time.sleep(3)
 r['network_inquiry']=rows
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 for n in (1,3,51):
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-240000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
