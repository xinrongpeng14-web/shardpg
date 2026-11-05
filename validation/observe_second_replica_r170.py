"""Read actual persistent stage and activity of the second nonempty migration."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/migration-observe-r170';out.mkdir(exist_ok=False)
r={'calls':[]}
queries={1:["SELECT operation_key,confirmed_stage,attempted_stage,outcome,evidence FROM partdist.scale_operation WHERE operation_key IN ('move:4:-2147483648:51:47','move:4:0:51:47')"],47:["SELECT to_jsonb(r) FROM partdist.replay_status() r", "SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id"],51:[]}
for n,port in ((1,18732),(47,18747),(51,18751)):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=12000 -c lock_timeout=2000',application_name='r170-readonly-migration-observer');c.autocommit=True
 for s in queries[n]+["SELECT pid,backend_type,state,wait_event_type,wait_event,pg_blocking_pids(pid),clock_timestamp()-query_start,left(query,300) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND (state='active' OR backend_type LIKE '%replay%')"]:
  x={'node':n,'sql':s,'at':time.time()};r['calls'].append(x)
  try:
   with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
  except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
  x['seconds']=time.time()-x['at'];(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
 c.close()
print(json.dumps(r,indent=2,default=str))
