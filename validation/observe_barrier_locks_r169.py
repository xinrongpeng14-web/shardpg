"""Observe the real management barrier lock waits without changing locks."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/barrier-locks-r169';out.mkdir(exist_ok=False)
r=[]
c=psycopg2.connect(host='127.0.0.1',port=18751,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=4000 -c lock_timeout=1000',application_name='r169-readonly-lock-observer');c.autocommit=True
for i in range(35):
 x={'at':time.time()};r.append(x)
 try:
  with c.cursor() as q:
   q.execute("SELECT pid,backend_type,state,wait_event_type,wait_event,pg_blocking_pids(pid),clock_timestamp()-query_start,left(query,400) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND (state='active' OR cardinality(pg_blocking_pids(pid))>0)");x['activity']=q.fetchall()
   q.execute("SELECT locktype,database,classid,objid,objsubid,mode,granted,pid FROM pg_locks WHERE locktype='advisory'");x['advisory']=q.fetchall()
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
 (out/'result.json').write_text(json.dumps(r,indent=2,default=str))
 time.sleep(1)
c.close()
print(json.dumps({'samples':len(r),'path':str(out)}))
