"""Actual flock contention and SQL cancellation on original data journals.
No files, peers, history or cursors are edited. Normal journal retries must
preserve committed history and recover after lock release without restart.
"""
import concurrent.futures,fcntl,hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r157/result.json').read_text())['passed']
out=root/'evidence/journal-lock-live-r157';out.mkdir(exist_ok=False)
r={'scope':__doc__,'checks':[]};ports={1:18732,3:18734,51:18751}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def connect(n,timeout=60000):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options=f'-c statement_timeout={timeout}',application_name='r157-journal-lock');c.autocommit=True;return c
def call(c,g):
 t=time.monotonic()
 try:
  with c.cursor() as q:q.execute('SELECT partdist.pg_raft_membership_status(%s)',(g,));return {'rows':q.fetchall(),'seconds':time.monotonic()-t}
 except psycopg2.Error as e:return {'error':{'code':e.pgcode,'message':str(e)},'seconds':time.monotonic()-t}
def healthy(n,g):
 end=time.monotonic()+180
 while True:
  with connect(n) as c:
   v=call(c,g)
   if v.get('rows') and v['rows'][0][0] is not None:
    m=v['rows'][0][0]
    if m['role'] in ('leader','follower') and m['last_applied']==m['journal_commit_index']==m['last_log_index']:return m
   with c.cursor() as q:
    q.execute('SELECT to_jsonb(s) FROM partdist.pg_raft_group_status() s WHERE group_id=%s',(g,));status=q.fetchone()[0]
    assert status['state']!='hardstate_error',status
  assert time.monotonic()<end,v;time.sleep(2)
try:
 for n,g in ((3,102012),(51,102013)):
  d=root/f'node{n}';start=(d/'server.log').stat().st_size
  for cancel in (False,True):
   x={'node':n,'group':g,'cancel':cancel,'before':healthy(n,g)};r['checks'].append(x);save()
   c=connect(n,1500 if cancel else 60000)
   try:
    with (d/f'.raft-group-{g:016x}.lock').open('rb') as lock:
     end=time.monotonic()+30
     while True:
      try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);break
      except BlockingIOError:assert time.monotonic()<end;time.sleep(.01)
     before=(d/f'pg_raft_durable_log.{g}').read_bytes();x['locked_sha256']=hashlib.sha256(before).hexdigest()
     with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
      future=pool.submit(call,c,g)
      if cancel:
       # Bounded future wait; finally always releases external flock even if
       # the SQL interrupt path is broken, preventing fixture deadlock.
       try:x['response']=future.result(timeout=8)
       finally:fcntl.flock(lock,fcntl.LOCK_UN)
       assert x['response'].get('error',{}).get('code')=='57014',x
      else:
       time.sleep(1);x['no_early_reply']=not future.done();assert x['no_early_reply'],future.result()
       assert (d/f'pg_raft_durable_log.{g}').read_bytes()==before,'journal mutated without owning manifest'
       fcntl.flock(lock,fcntl.LOCK_UN);x['response']=future.result(timeout=70)
       assert x['response'].get('rows') and x['response']['rows'][0][0] is not None,x
    with c.cursor() as q:q.execute('SELECT 1');assert q.fetchone()==(1,)
   finally:c.close()
   x['after']=healthy(n,g)
   for k in ('generation','config_index','config_term','phase','committed_voters','learners','configuration_snapshot_index','configuration_snapshot_term'):
    assert x['before'][k]==x['after'][k],(k,x)
   assert x['after']['journal_commit_index']>=x['before']['journal_commit_index'];x['passed']=True;save()
  with (d/'server.log').open('rb') as f:f.seek(start);log=f.read()
  (out/f'node{n}.log').write_bytes(log)
  assert f'waiting for durable journal lock for group {g}'.encode() in log
  assert f'group {g} fenced'.encode() not in log
 for n in (3,51):
  for g in (102012,102013):healthy(n,g)
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
print(json.dumps({'passed':True,'evidence':str(out)}))
