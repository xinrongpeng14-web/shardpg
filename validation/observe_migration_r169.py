"""Observe the original 51 -> 47 migration through existing status APIs.
Raft status may invoke normal recovery; no direct metadata/file repair is made.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/migration-observe-r169';out.mkdir(exist_ok=False)
r={'calls':[]}
for n,port in ((51,18751),(47,18747),(3,18734)):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=12000 -c lock_timeout=2000',application_name='r169-readonly-migration-observer');c.autocommit=True
 for s in ("SELECT to_jsonb(r) FROM partdist.replay_status() r", "SELECT pid,backend_type,state,wait_event_type,wait_event,pg_blocking_pids(pid),left(query,300) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND (state='active' OR backend_type LIKE '%replay%')", "SELECT to_jsonb(s) FROM partdist.pg_raft_group_status() s WHERE group_id IN (102012,102013)"):
  x={'node':n,'sql':s,'at':time.time()};r['calls'].append(x)
  try:
   with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
  except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
  x['seconds']=time.time()-x['at'];(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
 c.close()
print(json.dumps(r,indent=2,default=str))
