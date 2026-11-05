"""Low-rate read-only lock samples while the existing original-data reader runs.
No additional business request, backend cancellation, timeout override or metadata change.
"""
import concurrent.futures,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/read-lock-samples-r184';out.mkdir(exist_ok=False)
def sample(n,port):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=4000',application_name='r184-read-lock-observer');c.autocommit=True
 end=time.monotonic()+80
 try:
  with (out/f'node{n}.jsonl').open('w') as f:
   while time.monotonic()<end:
    x={'at':time.time()}
    try:
     with c.cursor() as q:
      q.execute("SELECT pid,application_name,state,wait_event_type,wait_event,pg_blocking_pids(pid),left(query,900),extract(epoch FROM clock_timestamp()-query_start) FROM pg_stat_activity WHERE state<>'idle' AND pid<>pg_backend_pid() ORDER BY query_start");x['activity']=q.fetchall()
      q.execute('SELECT locktype,relation::regclass::text,transactionid,mode,granted,pid FROM pg_locks WHERE NOT granted');x['locks']=q.fetchall()
    except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
    f.write(json.dumps(x,default=str)+'\n');f.flush();time.sleep(2)
 finally:c.close()
with concurrent.futures.ThreadPoolExecutor(max_workers=2) as p:
 for f in [p.submit(sample,n,port) for n,port in ((3,18734),(51,18751))]:f.result()
print(json.dumps({'sampled':True,'evidence':str(out)}))
