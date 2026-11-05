import json,pathlib,socket,time
import psycopg2
assert socket.gethostname()=='118ac2a4668c'
r={};out=pathlib.Path('/work/scale-e2e-v8/evidence/upgrade-data-r38')
for n,p in [(1,18732),(2,18733),(3,18734)]:
 c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile='/work/scale-e2e-v8/pgpass',connect_timeout=5);c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute('SET statement_timeout=10000')
   q.execute("SELECT pid,state,wait_event_type,wait_event,pg_blocking_pids(pid),clock_timestamp()-query_start,left(query,240) FROM pg_stat_activity WHERE datname=current_database() AND state<>'idle'");r[n]=q.fetchall()
 finally:c.close()
(out/'activity.json').write_text(json.dumps(r,indent=2,default=str));print(json.dumps(r,default=str))
