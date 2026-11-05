"""Read-only post-r218 PREPARE/promotion diagnosis; retain the original failed reads and node log window. No retries or business queries."""
import concurrent.futures,json,pathlib,re,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert (root/'evidence/stop-failed-read-r223/result.json').exists()
out=root/'evidence/prepare-diagnosis-r224';out.mkdir(exist_ok=False)
secret=re.compile(rb'(?:password\s*=\s*[^\s,;]+|postgres(?:ql)?://[^\s/@:]+:[^\s/@]+@)',re.I)
def node(n,port):
 r={'node':n,'calls':[]}
 def save():(out/f'node{n}.json').write_text(json.dumps(r,indent=2,default=str))
 c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=45000 -c lock_timeout=2000',application_name='r224-prepare-observer');c.autocommit=True
  queries=[
   "SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count()",
   'SELECT to_jsonb(p) FROM pg_prepared_xacts p',
   'SELECT to_jsonb(t) FROM partdist.dtx_coord_tx t WHERE dtxid>=126977 ORDER BY dtxid',
   'SELECT to_jsonb(t) FROM partdist.dtx_coord_branch t WHERE dtxid>=126977 ORDER BY dtxid',
   'SELECT to_jsonb(t) FROM partdist.dtx_outcome t WHERE dtxid>=126977 ORDER BY dtxid',
   "SELECT pid,backend_type,application_name,state,wait_event_type,wait_event,pg_blocking_pids(pid),clock_timestamp()-query_start,left(query,600) FROM pg_stat_activity WHERE state='active' AND pid<>pg_backend_pid()",
   'SELECT to_jsonb(m) FROM partdist.partition_map m WHERE partition_id IN (102012,102013)',
   'SELECT partdist.pg_raft_membership_status(102012),partdist.pg_raft_membership_status(102013)',
   'SELECT to_jsonb(s) FROM partdist.replay_status() s',
   'SELECT global_shard_id,local_oid,partdist.shard_baseline_status(local_oid) FROM partdist.shard_identity WHERE global_shard_id IN (102012,102013)',
   'SELECT to_jsonb(s) FROM partdist.pg_raft_group_status() s WHERE group_id IN (102012,102013)']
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
  with p.open('rb') as f:
   f.seek(max(0,p.stat().st_size-5000000));lines=f.readlines()
  window=b''.join(l for l in lines if b'2026-11-04 22:5' in l or b'2026-11-04 23:00' in l or b'2026-11-04 23:01' in l)
  (out/f'failure-window-node{n}.log').write_bytes(secret.sub(b'[credential redacted]',window))
  (out/f'current-tail-node{n}.log').write_bytes(secret.sub(b'[credential redacted]',b''.join(lines)[-180000:]))
 return n
with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
 for n in pool.map(lambda x:node(*x),((3,18734),(47,18747),(51,18751))):print('diagnosed',n,flush=True)
(out/'result.json').write_text(json.dumps({'scope':__doc__,'finished':True,'at':time.time()},indent=2))
