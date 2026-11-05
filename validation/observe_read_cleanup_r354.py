"""Read-only observation of r349's successful-read asynchronous cleanup.
Do not dispatch, alter decisions, close prepared transactions, or issue new
business reads. Record the original IDs for diagnosis if cleanup stalls.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/business-resume-r349/result.json').read_text());assert old.get('after_commit')
out=root/'evidence/read-cleanup-r354';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]}
for n,port in ((3,18734),(51,18751)):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=30000 -c lock_timeout=1000',application_name='r354-readonly-cleanup');c.autocommit=True
 try:
  for query in (
   'SELECT dtxid,coord_gsid,phase,created_at FROM partdist.dtx_coord_tx ORDER BY dtxid',
   'SELECT gid,transaction::text,prepared FROM pg_prepared_xacts ORDER BY gid',
   "SELECT pid,application_name,state,wait_event_type,wait_event,left(query,350) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active' ORDER BY pid"):
   x={'node':n,'sql':query,'at':time.time()};r['calls'].append(x)
   try:
    with c.cursor() as q:q.execute(query);x['rows']=q.fetchall()
   except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
   finally:x['seconds']=time.time()-x['at'];(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
 finally:c.close()
 p=root/f'node{n}/server.log'
 with p.open('rb') as f:f.seek(max(0,p.stat().st_size-200000));(out/f'node{n}.log').write_bytes(f.read())
r['complete']=True;(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
print(json.dumps({'complete':True,'evidence':str(out)}))
