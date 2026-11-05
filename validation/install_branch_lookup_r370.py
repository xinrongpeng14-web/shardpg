"""Install only the exact branch lookup SQL in the disposable cluster. DSO,
timeouts, votes, original transactions and all physical evidence are unchanged.
The selected PREPARE/marker still undergo exact physical verification and sync.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/orphan-read-diagnostic-r369/result.json').read_text())['complete']
assert json.loads((root/'evidence/continue-closure-r368/result.json').read_text()).get('error')
out=root/'evidence/install-branch-lookup-r370';out.mkdir(exist_ok=False)
source=pathlib.Path('/source/pg-partdist-src/sql/replayed_verdict.sql').read_text()
start='CREATE OR REPLACE FUNCTION partdist.prepared_branch_decision';end='REVOKE ALL ON FUNCTION partdist.prepared_branch_decision(oid,bigint,bigint) FROM PUBLIC;'
definition=source[source.index(start):source.index(end)+len(end)]
assert definition in pathlib.Path('/source/pg-partdist-src/sql/pg_partdist--1.0.sql').read_text()
r={'scope':__doc__,'definition':definition,'sha256':hashlib.sha256(definition.encode()).hexdigest(),'calls':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
try:
 for n,port in ((1,18732),(2,18733),(3,18734),(47,18747),(51,18751)):
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r370-exact-lookup-install');c.autocommit=True
  try:
   for s in ["SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')", "SELECT pg_get_functiondef('partdist.prepared_branch_decision(oid,bigint,bigint)'::regprocedure)", 'BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+definition+'\nCOMMIT;', "SELECT pg_get_functiondef('partdist.prepared_branch_decision(oid,bigint,bigint)'::regprocedure)"]:
    x={'node':n,'sql':s,'at':time.time()};r['calls'].append(x);save()
    try:
     with c.cursor() as q:q.execute(s);x['rows']=q.fetchall() if q.description else None
     if 'pg_prepared_xacts' in s:assert x['rows']==[(0,0,0,'on')]
    except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'context':e.diag.context};raise
    finally:x['seconds']=time.time()-x['at'];save()
  finally:c.close()
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
