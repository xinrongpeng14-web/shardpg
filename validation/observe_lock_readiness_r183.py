"""Read-only lock and recovery observation during original read verification; no metadata repair."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/lock-readiness-r183';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]}
queries=["SELECT pid,application_name,state,wait_event_type,wait_event,pg_blocking_pids(pid),left(query,700),extract(epoch FROM clock_timestamp()-query_start) FROM pg_stat_activity WHERE state<>'idle' AND pid<>pg_backend_pid() ORDER BY query_start", "SELECT locktype,relation::regclass::text,transactionid,mode,granted,pid FROM pg_locks WHERE NOT granted OR pid IS NULL", "SELECT to_jsonb(x) FROM pg_prepared_xacts x", "SELECT to_jsonb(x) FROM partdist.dtx_coord_tx x", "SELECT to_jsonb(x) FROM partdist.dtx_coord_branch x", "SELECT * FROM partdist.replay_status()"]
for n,port in ((3,18734),(51,18751),(47,18747)):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=30000 -c lock_timeout=2000',application_name='r183-lock-observer');c.autocommit=True
 for s in queries:
  x={'node':n,'sql':s,'at':time.time()};r['calls'].append(x)
  try:
   with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
  except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
  x['seconds']=time.time()-x['at'];(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
 c.close()
print(json.dumps({'evidence':str(out)}))
