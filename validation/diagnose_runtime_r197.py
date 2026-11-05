"""Read-only runtime waits and timing for the retained r195 recovery. No state repair or business request."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/diagnose-runtime-r197';out.mkdir(exist_ok=False)
r={'scope':__doc__,'nodes':{}}
for n,port in ((3,18734),(47,18747),(51,18751)):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=15000 -c lock_timeout=2000',application_name='r197-readonly-diagnosis');c.autocommit=True
 x={};r['nodes'][n]=x
 try:
  with c.cursor() as q:
   for label,s in (
    ('activity',"SELECT pid,application_name,state,wait_event_type,wait_event,extract(epoch FROM clock_timestamp()-query_start),pg_blocking_pids(pid),left(query,400) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active' ORDER BY query_start"),
    ('prepared',"SELECT gid,transaction::text,prepared FROM pg_prepared_xacts ORDER BY gid"),
    ('outcomes',"SELECT dtxid,verdict,commit_ts,decided_plsn,participants FROM partdist.dtx_outcome WHERE dtxid IN (122881,122882) ORDER BY dtxid")):
    t=time.time()
    try:q.execute(s);x[label]={'rows':q.fetchall(),'seconds':time.time()-t}
    except psycopg2.Error as e:x[label]={'code':e.pgcode,'message':e.diag.message_primary,'seconds':time.time()-t}
 finally:c.close()
 (out/'result.json').write_text(json.dumps(r,indent=2,default=str))
print(json.dumps(r,default=str))
