"""One read-only wait/CPU observation of r337/r316 closure; no business retry.
Does not change quotas, sessions, configuration, data or member state.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/closure-observation-r341';out.mkdir(exist_ok=False)
r={'scope':__doc__,'at':time.time(),'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
for name in ('cpu.max','cpu.stat','cpu.pressure','memory.current','memory.events','memory.pressure','io.pressure'):
 p=pathlib.Path('/sys/fs/cgroup')/name
 if p.exists():r[name]=p.read_text()
save()
for n,port in ((1,18732),(51,18751),(3,18734),(47,18747)):
 x={'node':n,'at':time.time()};r['calls'].append(x);save()
 try:
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=10000 -c lock_timeout=1000',application_name='r341-closure-observer');c.autocommit=True
  try:
   with c.cursor() as q:
    q.execute("SELECT pid,backend_type,application_name,state,wait_event_type,wait_event,query_start,substring(query FROM 'partdist[.][a-zA-Z_]+') AS function_name FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state IS DISTINCT FROM 'idle' ORDER BY query_start")
    x['rows']=q.fetchall()
  finally:c.close()
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
 x['seconds']=time.time()-x['at'];save()
r['complete']=True;save();print(json.dumps({'evidence':str(out),'seconds':time.time()-r['at']}))
