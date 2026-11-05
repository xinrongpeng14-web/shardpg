"""Bounded read-only recovery progress/blockers in the disposable fixture."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/upgrade-recovery-r118';r={'at':time.time(),'nodes':{}}
for n,p in ((1,18732),(3,18734),(49,18749),(51,18751)):
 c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=4,options='-c statement_timeout=6000',application_name='r118-recovery-observer');c.autocommit=True
  with c.cursor() as q:
   q.execute("SELECT pid,backend_type,application_name,state,wait_event_type,wait_event,extract(epoch from clock_timestamp()-query_start),pg_blocking_pids(pid),left(query,180) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND ((state<>'idle' AND query_start<clock_timestamp()-interval '2 seconds') OR backend_type LIKE 'pg_raft%') ORDER BY query_start LIMIT 20")
   r['nodes'][n]=q.fetchall()
 except psycopg2.Error as e:r['nodes'][n]={'code':e.pgcode,'message':e.diag.message_primary}
 finally:
  if c:c.close()
(out/('activity-'+str(int(r['at']))+'.json')).write_text(json.dumps(r,default=str,indent=2));print(json.dumps(r,default=str))
