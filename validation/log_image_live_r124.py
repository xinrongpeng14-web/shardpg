"""Real retained ParWAL/full-page images and CLOG slots, compared against the
two existing voting business replicas. No warning is removed by this test.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r124/result.json').read_text())['passed']
out=root/'evidence/log-image-live-r124';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'proofs':{}}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,statement,params=()):
 item={'node':n,'sql':statement,'params':params,'at':time.time()};r['calls'].append(item);save()
 c=psycopg2.connect(host='127.0.0.1',port={3:18734,51:18751}[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=240000 -c lock_timeout=5000',application_name='r124-log-image');c.autocommit=True
 try:
  with c.cursor() as q:q.execute(statement,params) if params else q.execute(statement);item['result']=q.fetchall();return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:c.close();item['seconds']=time.time()-item['at'];save()
try:
 r['warnings_before']={n:hashlib.sha256((root/f'node{n}/pg_parwal/{oid}/diverged').read_bytes()).hexdigest() for n,oid in ((3,26233),(51,18496))}
 for n,oid in ((3,26233),(51,18496)):
  deadline=time.monotonic()+600
  while True:
   try:
    recovery=sql(n,'SELECT partdist.pg_raft_group_local_recovery_status(102013)')[0][0]
    proof=sql(n,'SELECT partdist.shard_log_image_status(%s,%s)',(oid,recovery['physical_plsn']))[0][0]
    r['proofs'][n]={'recovery':recovery,'image':proof};save();break
   except psycopg2.Error as e:
    if e.pgcode not in ('55000','55P03','57014') or time.monotonic()>deadline:raise
    time.sleep(5)
  assert proof['implicit_zero_holes']==1
  assert proof['physical_images_verified'] and not proof['warning_archival_authorized']
  assert proof['verified_through_plsn']==recovery['physical_plsn'] and proof['blocks']>0 and proof['referenced_outcomes']>0
  try:
   sql(n,'BEGIN; SELECT partdist.shard_log_image_status(%s,%s)',(oid,recovery['physical_plsn']))
   raise AssertionError('explicit transaction comparison unexpectedly accepted')
  except psycopg2.Error as e:assert e.pgcode=='25001'
  try:
   sql(n,'SELECT partdist.shard_log_image_status(%s,%s)',(oid,recovery['physical_plsn']-1))
   raise AssertionError('incomplete log boundary unexpectedly accepted')
  except psycopg2.Error as e:assert 'verified boundary' in str(e),str(e)
  assert hashlib.sha256((root/f'node{n}/pg_parwal/{oid}/diverged').read_bytes()).hexdigest()==r['warnings_before'][n]
 assert r['proofs'][3]['image']==r['proofs'][51]['image']
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in (3,51):
  f=root/f'node{n}/server.log'
  with f.open('rb') as h:h.seek(max(0,f.stat().st_size-160000));(out/f'failure-node{n}.log').write_bytes(h.read())
 raise
