"""Install original-enrolment coverage validation in the five recovered r217 nodes.
Existing canonical proof/delivery/cleanup checks are unchanged. No direct row
cleanup, transaction completion or new decision is performed by this installer.
This SQL update is recorded separately from the r217 binary/source manifest.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r217/result.json').read_text())['passed']
source=pathlib.Path('/source/pg-partdist-src/sql/former_coordinator_dispatch.sql').read_text()
out=root/'evidence/install-dispatch-r220';out.mkdir(exist_ok=False)
r={'scope':__doc__,'source_sha256':hashlib.sha256(source.encode()).hexdigest(),'nodes':{}}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
try:
 for n,port in ((1,18732),(2,18733),(3,18734),(47,18747),(51,18751)):
  x={'at':time.time(),'calls':[]};r['nodes'][n]=x;save()
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000 -c lock_timeout=10000',application_name='r220-dispatch-install');c.autocommit=True
  try:
   with c.cursor() as q:
    q.execute("SELECT md5(prosrc) FROM pg_proc WHERE oid='partdist.dtx_deliver_terminal(bigint,bigint,integer,bigint)'::regprocedure");x['old_hash']=q.fetchone()[0]
    command='BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+source+'\nCOMMIT;'
    x['calls'].append({'sql':command,'at':time.time()});save();q.execute(command)
    q.execute("SELECT md5(prosrc),current_setting('shardpg.first_shard_coordinator') FROM pg_proc WHERE oid='partdist.dtx_deliver_terminal(bigint,bigint,integer,bigint)'::regprocedure");x['new_hash'],vacu=q.fetchone();assert vacu=='on' and x['new_hash']!=x['old_hash']
    q.execute('SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)');x['pending']=q.fetchone()
    x['seconds']=time.time()-x['at'];save();print('installed',n,flush=True)
  finally:c.close()
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
