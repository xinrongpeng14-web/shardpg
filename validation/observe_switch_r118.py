"""Read-only bounded live wait/blocker evidence for the marked disposable test."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/switch-business-migration-r118';assert out.exists()
connections={};deadline=time.monotonic()+1800
with (out/'wait-samples.jsonl').open('x') as f:
 try:
  while time.monotonic()<deadline:
   try:r=json.loads((out/'result.json').read_text())
   except (json.JSONDecodeError,FileNotFoundError):time.sleep(0.1);continue
   if r.get('passed') or r.get('error'):break
   sample={'at':time.time(),'current_sql':(r['calls'][-1]['sql'] if r['calls'] else 'CLI switch-replica'),'nodes':{}}
   for n,p in ((1,18732),(3,18734),(49,18749),(51,18751)):
    try:
     c=connections.get(n)
     if c is None or c.closed:
      c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=3,options='-c statement_timeout=3000',application_name='r118-migration-observer');c.autocommit=True;connections[n]=c
     with c.cursor() as q:
      q.execute("SELECT pid,backend_type,application_name,state,wait_event_type,wait_event,extract(epoch from clock_timestamp()-query_start),pg_blocking_pids(pid),left(query,180) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND ((state<>'idle' AND query_start<clock_timestamp()-interval '2 seconds') OR (backend_type LIKE 'pg_raft%' OR backend_type='pg_partdist asynchronous commit')) ORDER BY query_start LIMIT 12")
      sample['nodes'][n]={'activity':q.fetchall()}
      q.execute("SELECT pid,mode,granted,database,classid,objid,objsubid,waitstart FROM pg_locks WHERE locktype='advisory' ORDER BY pid,classid,objid")
      sample['nodes'][n]['advisory']=q.fetchall()
    except psycopg2.Error as e:
     sample['nodes'][n]={'code':e.pgcode,'message':e.diag.message_primary}
     c=connections.pop(n,None)
     if c:c.close()
   f.write(json.dumps(sample,default=str)+'\n');f.flush();time.sleep(3)
 finally:
  for c in connections.values():c.close()
print('Observer finished; evidence:',out/'wait-samples.jsonl')
