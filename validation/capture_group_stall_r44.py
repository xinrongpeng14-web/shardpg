"""Read-only activity/lock evidence from the r44 four-group restart."""
import json,pathlib,socket
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/upgrade-group-membership-r44'; r={}
for n,port in [(1,18732),(2,18733),(3,18734)]:
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=10000 -c lock_timeout=1000',application_name='r44-lock-diagnostic')
 try:
  with c.cursor() as q:
   q.execute("SELECT pid,backend_type,state,wait_event_type,wait_event,pg_blocking_pids(pid),clock_timestamp()-query_start,left(query,300) FROM pg_stat_activity WHERE datname=current_database() AND state<>'idle'")
   r[n]={'activity':q.fetchall()}
   q.execute('SELECT pid,locktype,mode,granted,relation::regclass,transactionid,classid,objid,objsubid FROM pg_locks WHERE NOT granted')
   r[n]['locks']=q.fetchall()
 finally:c.close()
 (out/f'diagnostic-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-80000:])
(out/'stall-activity.json').write_text(json.dumps(r,indent=2,default=str))
print(json.dumps(r,default=str))
