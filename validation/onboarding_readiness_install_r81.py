"""Install the production table-readiness SQL on fixture metadata participants; negative role/no-operation tests. No fence removal."""
import json,pathlib,socket,hashlib
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/voting-replicas-r80-r2/result.json').read_text())['passed']
out=root/'evidence/onboarding-readiness-install-r81';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]};ports={1:18732,2:18733,3:18734,49:18749}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s):
 x={'node':n,'sql':s};r['calls'].append(x);save();c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=120000 -c lock_timeout=2000');c.autocommit=True
 try:
  with c.cursor() as q:q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:c.close();save()
try:
 source=pathlib.Path('/source/pg-partdist-src/sql/onboarding_readiness.sql').read_text();r['source_sha256']=hashlib.sha256(source.encode()).hexdigest()
 for n in ports:sql(n,'BEGIN;SET LOCAL citus.enable_ddl_propagation=off;\n'+source+'\nCOMMIT;')
 for n,q,expected in [(1,"SELECT partdist.shardpg_onboarding_readiness('pg_catalog.pg_class'::regclass)",'55000'),(49,"SELECT partdist.shardpg_onboarding_readiness('pg_catalog.pg_class'::regclass)",'42501')]:
  try:sql(n,q);raise AssertionError('invalid activation readiness accepted')
  except psycopg2.Error as e:assert e.pgcode==expected
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:r['error']=repr(e);save();raise
