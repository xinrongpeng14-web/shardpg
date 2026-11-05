"""Restore original former-coordinator delivery/metadata cleanup after independently validated terminal decision.
C runtime stays r180; this is only the bounded original-registration dispatch SQL update. No transaction or routing rows edited.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r180/result.json').read_text())['installed']
out=root/'evidence/upgrade-former-coordinator-r182';out.mkdir(exist_ok=False)
r={'scope':__doc__,'runtime_c':'r180','nodes':[]}
source=pathlib.Path('/source/pg-partdist-src/sql/former_coordinator_dispatch.sql').read_text()
assert source[source.index('CREATE OR REPLACE'):source.index('REVOKE ALL')] in pathlib.Path('/source/pg-partdist-src/sql/pg_partdist--1.0.sql').read_text()
r['sql_sha256']=hashlib.sha256(source.encode()).hexdigest()
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
try:
 for n,port in ((51,18751),(3,18734),(47,18747),(1,18732),(2,18733)):
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r182-former-coordinator-upgrade');c.autocommit=True
  x={'node':n,'at':time.time()};r['nodes'].append(x);save()
  try:
   with c.cursor() as q:
    q.execute("SELECT pg_get_functiondef('partdist.dtx_dispatch()'::regprocedure)");x['before_sha256']=hashlib.sha256(q.fetchone()[0].encode()).hexdigest()
    q.execute('BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+source+'\nCOMMIT;')
    q.execute("SELECT current_setting('shardpg.first_shard_coordinator')");assert q.fetchone()==('on',)
    q.execute("SELECT pg_get_functiondef('partdist.dtx_dispatch()'::regprocedure)");x['after_sha256']=hashlib.sha256(q.fetchone()[0].encode()).hexdigest()
    x['installed']=True
  except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary};raise
  finally:c.close();x['seconds']=time.time()-x['at'];save()
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
