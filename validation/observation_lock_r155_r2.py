"""Live regression of recovery observation lock upgrade; preserve all warnings.
Use an ordinary zero-row SELECT to hold a real AccessShare relation lock and require the product observer to
return retryable 55P03 rather than deadlock while upgrading its own read lock.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r155/result.json').read_text())['passed']
out=root/'evidence/observation-lock-r155-r2';out.mkdir(exist_ok=False)
r={'scope':__doc__,'checks':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
def connect(port):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=30,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r155-observer-lock');c.autocommit=True;return c
try:
 for n,port,g,oid in ((3,18734,102012,26300),(51,18751,102013,18496)):
  p=root/f'node{n}/pg_parwal/{oid}/diverged';old=hashlib.sha256(p.read_bytes()).hexdigest()
  holder=connect(port);observer=connect(port)
  try:
   with holder.cursor() as q:
    q.execute('SELECT %s::oid::regclass::text',(oid,));rel=q.fetchone()[0]
    q.execute('BEGIN');q.execute('SELECT 1 FROM '+rel+' LIMIT 0')
   with observer.cursor() as q:
    q.execute('SET shardpg.test_replica_observation_fault=0')
    start=time.monotonic()
    try:q.execute('SELECT partdist.handover_peer_observation(%s)',(g,));raise AssertionError('exclusive observer accepted a conflicting relation lock')
    except psycopg2.Error as e:
     x={'node':n,'group':g,'code':e.pgcode,'message':str(e),'seconds':time.monotonic()-start};r['checks'].append(x);save()
     assert e.pgcode=='55P03' and 'physical comparison requires an idle replica' in str(e),x
    q.execute('SELECT 1');assert q.fetchone()==(1,)
   assert hashlib.sha256(p.read_bytes()).hexdigest()==old
  finally:
   try:
    with holder.cursor() as q:q.execute('ROLLBACK')
   finally:holder.close();observer.close()
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
