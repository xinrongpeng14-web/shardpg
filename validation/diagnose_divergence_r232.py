"""Observe the original node51/group102013 promotion divergence and native COMMIT marker evidence. No flag changes, replay enable, row repair or transaction completion."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/divergence-diagnosis-r232';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
c=psycopg2.connect(host='127.0.0.1',port=18751,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r232-divergence-observer');c.autocommit=True
try:
 for s in (
  "SELECT partdist.pg_raft_check_fastpath_divergence(18496::oid),partdist.shard_divergence(18496::oid),(SELECT to_jsonb(s) FROM partdist.replay_status() s WHERE shard=18496),partdist.shard_baseline_status(18496::oid)",
  'SELECT to_jsonb(p) FROM pg_prepared_xacts p',
  "WITH x AS MATERIALIZED (SELECT plsn,descriptor,record_hex FROM partdist.pg_raft_group_committed_records(102013,0,partdist.pg_raft_group_committed_plsn(102013)) WHERE flags=2 AND info=0 ORDER BY plsn DESC LIMIT 20), now_xid AS MATERIALIZED (SELECT pg_current_xact_id()::text::bigint AS xid) SELECT x.*,(((descriptor->>'gxid')::bigint)>>48) AS origin_group, ((descriptor->>'gxid')::bigint & 281474976710655) AS native_xid, pg_xact_status((xid-xid%4294967296+((descriptor->>'gxid')::bigint & 281474976710655)-CASE WHEN xid-xid%4294967296+((descriptor->>'gxid')::bigint & 281474976710655)>xid THEN 4294967296 ELSE 0 END)::text::xid8) FROM x,now_xid"):
  x={'sql':s,'at':time.time()};r['calls'].append(x);save()
  try:
   with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
  except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail}
  x['seconds']=time.time()-x['at'];save()
 r['finished']=True
finally:c.close();save()
print(json.dumps(r,default=str))
