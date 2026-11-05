"""Real PostgreSQL foreground refresh under a held replication claim.
Use a row lock (no metadata changes) to pause a real committed-index replay.
Verify background skip, foreground wait/cancel/retry and original CTS retention.
No fault hooks, synthetic outcomes, cursor edits or membership bypasses.
"""
import concurrent.futures,json,pathlib,socket,time,threading
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r159-resume/result.json').read_text())['passed']
out=root/'evidence/foreground-refresh-r159';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]};guard=threading.Lock();connections=[]
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def conn(n,label):
 c=psycopg2.connect(host='127.0.0.1',port={1:18732,3:18734,51:18751}[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=30,
  options='-c statement_timeout=90000 -c lock_timeout=0',application_name='r159-refresh-'+label)
 c.autocommit=True;connections.append(c);return c
def sql(c,s,args=()):
 x={'pid':c.get_backend_pid(),'sql':s,'args':args,'at':time.time()}
 with guard:r['calls'].append(x);save()
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:
  x['seconds']=time.time()-x['at']
  with guard:save()
pool=concurrent.futures.ThreadPoolExecutor(max_workers=2);locker=None
try:
 monitor=conn(3,'monitor');m=sql(monitor,'SELECT partdist.pg_raft_membership_status(102012)')[0][0]
 leader=m['leader_node'];assert leader in (3,51)
 if leader!=3:monitor=conn(leader,'monitor-leader')
 follower=conn(51 if leader==3 else 3,'nonleader')
 holder=conn(leader,'holder');locker=conn(leader,'row-lock');foreground=conn(leader,'foreground');cancel=conn(leader,'cancel')
 for c in (holder,locker,foreground,cancel):sql(c,'SELECT partdist.pg_raft_membership_status(102012)')
 r['before']=sql(monitor,'SELECT partdist.pg_raft_membership_status(102012)')[0][0]
 assert sql(monitor,'SELECT * FROM partdist.dtx_peek(102012,102401)')==[(1,3100003)]
 sql(locker,'BEGIN');sql(locker,'SELECT plsn FROM partdist.dtx_outcome_replay WHERE coord_gsid=102012 FOR UPDATE')
 held=pool.submit(sql,holder,'SELECT partdist.dtx_refresh_required(102012)')
 deadline=time.monotonic()+20
 while True:
  blocked=sql(monitor,'SELECT pg_blocking_pids(%s)',(holder.get_backend_pid(),))[0][0]
  if locker.get_backend_pid() in blocked:break
  assert not held.done(),'refresh must wait at the existing projection row lock'
  assert time.monotonic()<deadline,'holder did not reach projection; preserve failure'
  time.sleep(.1)
 assert sql(monitor,'SELECT partdist.dtx_refresh(102012)')==[(False,)]
 sql(cancel,'SET statement_timeout=1500')
 try:sql(cancel,'SELECT partdist.dtx_refresh_required(102012)');raise AssertionError('required refresh ignored claim')
 except psycopg2.Error as e:assert e.pgcode=='57014'
 assert sql(cancel,'SELECT 1')==[(1,)]
 pending=pool.submit(sql,foreground,'SELECT partdist.dtx_record_commit(102012,102401,ARRAY[102012,102013]::bigint[],9999999)')
 time.sleep(1);assert not pending.done(),'foreground must not treat busy as refreshed'
 sql(locker,'ROLLBACK');locker=None
 assert held.result(timeout=90)==[(True,)]
 assert pending.result(timeout=90)==[(3100003,)]
 sql(cancel,'SET statement_timeout=90000')
 assert sql(cancel,'SELECT partdist.dtx_refresh_required(102012)')==[(True,)]
 try:sql(follower,'SELECT partdist.dtx_refresh_required(102012)');raise AssertionError('nonleader accepted required refresh')
 except psycopg2.Error as e:assert e.pgcode=='55000'
 assert sql(monitor,'SELECT partdist.dtx_record_commit(102012,102401,ARRAY[102012,102013]::bigint[],9999999)')==[(3100003,)]
 try:sql(monitor,'SELECT partdist.dtx_record_commit(102012,102401,ARRAY[102012]::bigint[],9999999)');raise AssertionError('participants changed')
 except psycopg2.Error as e:assert 'original coordinator and participants' in str(e)
 r['after']=sql(monitor,'SELECT partdist.pg_raft_membership_status(102012)')[0][0]
 for k in ('current_term','config_index','committed_voters','journal_commit_index','last_log_index'):
  assert r['before'][k]==r['after'][k],(k,r['before'],r['after'])
 for c in (monitor,follower):assert sql(c,'SELECT * FROM partdist.dtx_peek(102012,102401)')==[(1,3100003)]
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if locker:
  try:sql(locker,'ROLLBACK')
  finally:locker.close()
 pool.shutdown(wait=True)
 for c in connections:c.close()
 for n in (1,3,51):
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-160000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
