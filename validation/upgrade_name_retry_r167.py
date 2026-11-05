"""Install the exact node-name retry definition after its C reconciliation path.
No membership, address, identity, progress or operation rows are edited.
"""
import hashlib,json,pathlib,re,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r167/result.json').read_text())['passed']
out=root/'evidence/upgrade-name-retry-r167';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'installed_nodes':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
source=pathlib.Path('/source/pg-partdist-src/sql/scale_operations.sql').read_text()
definition=re.search(r'CREATE OR REPLACE FUNCTION shardpg\.set_node_name\(.*?END \$fn\$;',source,re.S).group()
assert 'name_request' in definition
assert definition in pathlib.Path('/source/pg-partdist-src/sql/pg_partdist--1.0.sql').read_text()
r['definition_sha256']=hashlib.sha256(definition.encode()).hexdigest();save()
try:
 for n,p in ((1,18732),(2,18733),(3,18734),(47,18747),(49,18749),(51,18751),(57,18757)):
  c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r167-admission-definition');c.autocommit=True
  x={'node':n,'at':time.time()};r['calls'].append(x);save()
  try:
   with c.cursor() as q:
    q.execute('BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+definition+'\nCOMMIT;')
    q.execute("SELECT pg_get_functiondef('shardpg.set_node_name(text,integer,text)'::regprocedure)")
    assert 'name_request' in q.fetchone()[0]
    q.execute("SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count()")
    x['state']=q.fetchone();assert x['state']==('on',0,0)
   r['installed_nodes'].append(n)
  except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary};raise
  finally:c.close();x['seconds']=time.time()-x['at'];save()
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
