"""Bounded read-only lock/wait samples; preserve blocker evidence without cancelling database work."""
import json,pathlib,socket,threading,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/waits-r199';out.mkdir(exist_ok=False)
def sample(n,p):
 c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=10000',application_name='r199-waits');c.autocommit=True
 try:
  with (out/f'node{n}.jsonl').open('w') as f:
   for _ in range(12):
    with c.cursor() as q:
     q.execute("SELECT pid,application_name,wait_event_type,wait_event,extract(epoch FROM clock_timestamp()-query_start),pg_blocking_pids(pid),left(query,1000) FROM pg_stat_activity WHERE state='active' AND pid<>pg_backend_pid() ORDER BY query_start")
     f.write(json.dumps({'at':time.time(),'rows':q.fetchall()},default=str)+'\n');f.flush()
    time.sleep(2)
 finally:c.close()
threads=[threading.Thread(target=sample,args=x) for x in ((3,18734),(47,18747),(51,18751))]
for t in threads:t.start()
for t in threads:t.join()
print(str(out))
