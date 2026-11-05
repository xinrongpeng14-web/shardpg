"""Read original source retirement/slot state after cancellation and restart."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/source-retirement-observe-r128';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]}
c=psycopg2.connect(host='127.0.0.1',port=18749,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=30000 -c citus.override_table_visibility=false',application_name='r128-source-observation');c.autocommit=True
try:
 with c.cursor() as q:
  for s in ['SELECT partdist.pg_raft_local_incarnation_status(102013)','SELECT partdist.pg_raft_group_lifetime_status(102013)','SELECT partdist.pg_raft_membership_status(102013)',"SELECT current_setting('shardpg.test_replica_cleanup_fault'),(SELECT count(*) FROM partdist.replica_cleanup_receipt WHERE group_id=102013),(SELECT count(*) FROM pg_class WHERE oid=18187),(SELECT count(*) FROM partdist.shard_identity WHERE global_shard_id=102013)"]:
   x={'sql':s,'at':time.time()};r['calls'].append(x)
   try:q.execute(s);x['rows']=q.fetchall()
   except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
   (out/'result.json').write_text(json.dumps(r,indent=2,default=str))
finally:c.close()
with (root/'node49/server.log').open('rb') as f:f.seek(max(0,(root/'node49/server.log').stat().st_size-200000));(out/'source-tail.log').write_bytes(f.read())
print(json.dumps(r,default=str))
