"""Read-only lock diagnosis, plus cancel only the blocked test SELECT."""
import json,pathlib,socket
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'data-prepare-lock-r39-r2'
c=psycopg2.connect(host='127.0.0.1',port=18733,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=15000 -c lock_timeout=2000',application_name='r39-lock-diagnostics')
# Keep read-only diagnostics in a transaction; rollback avoids optional PRE_COMMIT maintenance.
r={}
with c.cursor() as q:
 q.execute('SELECT gid,transaction FROM pg_prepared_xacts');r['prepared']=q.fetchall()
 q.execute("SELECT pid,query,state,wait_event_type,wait_event,pg_blocking_pids(pid) FROM pg_stat_activity WHERE state<>'idle' AND pid<>pg_backend_pid()");r['activity']=q.fetchall()
 q.execute("SELECT mode,granted,pid FROM pg_locks WHERE relation='public.r29_witness_probe_102012'::regclass");r['locks']=q.fetchall()
 (out/'blocked-activity.json').write_text(json.dumps(r,indent=2,default=str))
 for row in r['activity']:
  if row[1]=='SELECT gid FROM pg_prepared_xacts':
   q.execute('SELECT pg_cancel_backend(%s)',(row[0],));r.setdefault('cancelled_test_select',[]).append([row[0],q.fetchone()[0]])
c.rollback();c.close();(out/'blocked-activity.json').write_text(json.dumps(r,indent=2,default=str));print(json.dumps(r,default=str))
