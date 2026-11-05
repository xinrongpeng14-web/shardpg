"""One read-only observation of active cleanup RPCs in the disposable fixture."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/cleanup-wait-observe-r128';out.mkdir(exist_ok=False)
r={}
for n,p in ((1,18732),(49,18749),(51,18751),(3,18734)):
 c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=15000',application_name='r128-cleanup-wait-observation');c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute("SELECT pid,application_name,state,wait_event_type,wait_event,clock_timestamp()-query_start,pg_blocking_pids(pid),left(query,220) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active' AND (application_name LIKE 'r127%%' OR query LIKE '%%cleanup_retired_replica%%' OR query LIKE '%%replica_move_cleanup_evidence%%' OR query LIKE '%%pg_raft_group_verify_replicas%%' OR query LIKE '%%pg_raft_group_retire_removed%%')")
   r[n]=q.fetchall()
 finally:c.close()
 (out/'result.json').write_text(json.dumps(r,indent=2,default=str))
print(json.dumps(r,default=str))
