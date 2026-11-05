"""Bounded read-only diagnostics during the unchanged replica verification retry."""
import concurrent.futures,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/verify-wait-r162';out.mkdir(exist_ok=False)
r={'scope':__doc__,'samples':[]}
def observe(n):
 d={'node':n,'at':time.time()};c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=18734 if n==3 else 18751,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=10000',application_name='r162-read-only-diagnostic');c.autocommit=True
  with c.cursor() as q:
   q.execute("SELECT pid,application_name,state,wait_event_type,wait_event,extract(epoch from clock_timestamp()-query_start),left(query,300),pg_blocking_pids(pid) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state<>'idle' ORDER BY pid")
   d['activity']=q.fetchall()
 except psycopg2.Error as e:d['error']={'code':e.pgcode,'message':e.diag.message_primary or str(e)}
 finally:
  if c:c.close()
  d['seconds']=time.time()-d['at']
 return d
for i in range(3):
 sample={'at':time.time(),'pressure':{p:pathlib.Path('/proc/pressure/'+p).read_text() for p in ('cpu','memory','io')}}
 with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:sample['nodes']=list(ex.map(observe,(3,51)))
 r['samples'].append(sample);(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
 if i<2:time.sleep(15)
print(str(out))
