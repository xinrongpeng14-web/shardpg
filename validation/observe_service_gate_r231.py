"""Observe actual startup/election recovery; test old local route access while a current leader is not yet service-ready. No injected ready flag, no business writes; always ROLLBACK the LIMIT 0 probe. A natural race is recorded, not counted as a rejection."""
import concurrent.futures,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/quiesce-r226/result.json').read_text())['passed']
out=root/'evidence/service-gate-r231';out.mkdir(exist_ok=False)
def observe(n,port):
 r={'node':n,'observations':[]};deadline=time.monotonic()+1500;c=None
 def save():(out/f'node{n}.json').write_text(json.dumps(r,indent=2,default=str))
 try:
  while time.monotonic()<deadline:
   try:
    if c is None or c.closed:
     c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=3,options='-c statement_timeout=15000 -c lock_timeout=2000',application_name='r231-service-observer');c.autocommit=True
    with c.cursor() as q:
     q.execute("SELECT group_id,state,current_term,partdist.pg_raft_group_service_ready(group_id) FROM partdist.pg_raft_group_status() WHERE group_id IN (102012,102013) ORDER BY group_id")
     rows=q.fetchall();x={'at':time.time(),'state':rows};r['observations'].append(x);save()
     for group,state,term,ready in rows:
      if state!='leader' or ready:continue
      probe={'group':group,'term':term,'sql':f'SELECT id FROM public.r29_witness_probe_{group} LIMIT 0'};x['probe']=probe;save()
      q.execute('BEGIN')
      try:
       q.execute(probe['sql']);probe['returned']=q.fetchall()
      except psycopg2.Error as e:
       probe['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail}
       if e.pgcode=='55000' and 'has not completed current-term physical recovery' in (e.diag.message_primary or ''):r['pending_leader_rejected']=True
      finally:q.execute('ROLLBACK');save()
      if r.get('pending_leader_rejected'):return r
    recovery=root/'evidence/upgrade-recovery-r227/result.json'
    if recovery.exists():
     status=json.loads(recovery.read_text())
     if status.get('passed') or status.get('error'):break
   except psycopg2.Error as e:
    r['observations'].append({'at':time.time(),'connection_or_status':{'code':e.pgcode,'message':e.diag.message_primary}});save()
    if c:c.close()
    c=None
   time.sleep(3)
 finally:
  if c:c.close()
  r['finished']=True;save()
 return r
with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
 results=list(pool.map(lambda item:observe(*item),((3,18734),(47,18747),(51,18751))))
r={'scope':__doc__,'observed_pending_rejection':any(x.get('pending_leader_rejected') for x in results),'finished':True}
(out/'result.json').write_text(json.dumps(r,indent=2));print(json.dumps(r))
