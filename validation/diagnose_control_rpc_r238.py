"""Read-only diagnosis of original read 131073 and independent self-control connection latency; no business retry."""
import concurrent.futures,json,pathlib,re,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/native-r143-resume-r230/result.json').read_text()).get('error')
out=root/'evidence/control-rpc-r238';out.mkdir(exist_ok=False)
def inspect(n,port):
 r={'node':n,'calls':[]};c=None
 def save():(out/f'node{n}.json').write_text(json.dumps(r,indent=2,default=str))
 try:
  t=time.monotonic()
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=45000 -c lock_timeout=2000',application_name='r238-control-diagnosis');c.autocommit=True
  r['connect_seconds']=time.monotonic()-t
  queries=[
   "SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)",
   'SELECT to_jsonb(t) FROM partdist.dtx_outcome t WHERE dtxid=131073',
   'SELECT to_jsonb(t) FROM partdist.dtx_coord_tx t WHERE dtxid=131073',
   'SELECT to_jsonb(t) FROM partdist.dtx_coord_branch t WHERE dtxid=131073',
   'SELECT to_jsonb(t) FROM partdist.dtx_participant t WHERE dtxid=131073',
   "SELECT pid,backend_type,application_name,state,wait_event_type,wait_event,pg_blocking_pids(pid),clock_timestamp()-query_start,left(query,600) FROM pg_stat_activity WHERE state='active' AND pid<>pg_backend_pid()",
   "SELECT group_id,state,current_term,commit_index,last_applied,partdist.pg_raft_group_service_ready(group_id) FROM partdist.pg_raft_group_status() WHERE group_id IN (102012,102013)"]
  if n==47:queries += ["SELECT partdist.dtx_self('SELECT 1')" for _ in range(6)]
  for s in queries:
   x={'sql':s,'at':time.time()};r['calls'].append(x);save()
   try:
    with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
   except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail}
   x['seconds']=time.time()-x['at'];save()
  r['finished']=True
 finally:
  if c:c.close()
  save()
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-1500000));raw=f.read()
  raw=re.sub(rb'password\s*=\s*[^\s,;]+',b'[credential redacted]',raw,flags=re.I)
  (out/f'node{n}-tail.log').write_bytes(raw)
 return n
with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
 for n in pool.map(lambda x:inspect(*x),((3,18734),(47,18747),(51,18751))):print('diagnosed',n,flush=True)
(out/'result.json').write_text(json.dumps({'scope':__doc__,'finished':True,'at':time.time()},indent=2))
