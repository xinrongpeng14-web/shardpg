"""Bounded read-only diagnosis while original post-transfer proof retries."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/observe-handover-r158';out.mkdir(exist_ok=False)
r={'scope':__doc__,'nodes':{}}
try:
 for n,port in ((3,18734),(51,18751)):
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=15,options='-c statement_timeout=30000',application_name='r158-handover-diagnosis');c.autocommit=True
  try:
   with c.cursor() as q:
    q.execute("SELECT pid,application_name,state,wait_event_type,wait_event,extract(epoch from now()-query_start),left(query,350),pg_blocking_pids(pid) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active' ORDER BY query_start")
    r['nodes'][n]={'active':q.fetchall()}
    q.execute("SELECT primary_node,primary_term FROM partdist.partition_map WHERE partition_id=102013");r['nodes'][n]['route']=q.fetchall()
    q.execute("SELECT to_jsonb(s) FROM partdist.replay_status() s");r['nodes'][n]['replay']=q.fetchall()
  finally:c.close()
  (out/'result.json').write_text(json.dumps(r,indent=2,default=str))
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-250000));(out/f'node{n}.log').write_bytes(f.read())
 r['observation_complete']=True
except BaseException as e:r['error']=repr(e);raise
finally:(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
print(json.dumps(r,default=str))
