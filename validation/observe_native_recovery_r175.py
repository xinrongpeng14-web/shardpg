"""Read-only diagnosis while original transaction 114689 recovers; no retry of business writes."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/native-recovery-observe-r175';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'files':{}}
for n,port in ((3,18734),(51,18751),(1,18732)):
 p=root/f'node{n}/server.log'
 with p.open('rb') as f:f.seek(max(0,p.stat().st_size-160000));(out/f'node{n}.log').write_bytes(f.read())
 for oid in ({51:(18689,18496),3:(26300,26233),1:()}[n]):
  p=root/f'node{n}/pg_parwal/{oid}/diverged'
  r['files'][str(p.relative_to(root))]=p.read_text() if p.exists() else None
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),
  connect_timeout=10,options='-c statement_timeout=8000 -c lock_timeout=2000',application_name='r175-native-readonly-observer');c.autocommit=True
 try:
  for s in ("SELECT pid,backend_type,state,wait_event_type,wait_event,pg_blocking_pids(pid),clock_timestamp()-query_start,left(query,700) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active'",
            "SELECT to_jsonb(x) FROM pg_prepared_xacts x",
            "SELECT to_jsonb(p) FROM partdist.dtx_coord_tx p WHERE dtxid=114689",
            "SELECT * FROM partdist.dtx_pending_list()",
            "SELECT to_jsonb(p) FROM partdist.partition_map p WHERE partition_id IN (102012,102013)"):
   x={'node':n,'sql':s,'at':time.time()};r['calls'].append(x)
   try:
    with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
   except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
   x['seconds']=time.time()-x['at'];(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
 finally:c.close()
print(json.dumps(r,indent=2,default=str))
