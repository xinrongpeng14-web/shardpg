"""Read-only r41 contention evidence, never changes the prepared transaction."""
import json,pathlib,socket
import psycopg2
assert socket.gethostname()=='118ac2a4668c'
b=pathlib.Path('/work/scale-e2e-v8');o=b/'evidence'/'upgrade-projection-r41';r={}
for n,p in [(1,18732),(2,18733),(3,18734)]:
 c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(b/'pgpass'),connect_timeout=8,options='-c statement_timeout=10000 -c lock_timeout=1000',application_name='r41-read-only-diagnostic')
 try:
  with c.cursor() as q:
   q.execute("SELECT pid,backend_type,state,wait_event_type,wait_event,pg_blocking_pids(pid),clock_timestamp()-query_start,left(query,250) FROM pg_stat_activity WHERE datname=current_database() AND state <> 'idle'");r[n]={'activity':q.fetchall()}
   q.execute('SELECT * FROM partdist.pg_raft_group_status()');r[n]['status']=q.fetchall()
   q.execute('SELECT pid,locktype,mode,granted,relation::regclass,transactionid,classid,objid,objsubid FROM pg_locks WHERE NOT granted');r[n]['locks']=q.fetchall()
 finally:c.close()
(o/'contention.json').write_text(json.dumps(r,indent=2,default=str));print(json.dumps(r,default=str))
