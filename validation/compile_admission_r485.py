"""Compile actual revised add_node SQL on disposable node63, then roll it back.
This only checks PostgreSQL compilation and rollback, not the new wait behavior.
"""
import hashlib,json,os,pathlib,re,socket,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/repeat-admit-node64-r482/result.json').read_text())['passed']
out=root/'evidence/compile-admission-r485';out.mkdir(exist_ok=False)
r={'scope':__doc__,'started':time.time(),'rollback_returned':False}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,ensure_ascii=False));p.replace(out/'result.json')
def extract(path):
 s=path.read_text();a=s.index('CREATE OR REPLACE FUNCTION shardpg.add_node(p_host text,p_port integer)');b=s.index('END $fn$;',a)+len('END $fn$;');return s[a:b]
try:
 save();base=pathlib.Path('/source/pg-partdist-src/sql');parts=[extract(base/n) for n in ('node_admission.sql','pg_partdist--1.0.sql','scale_operations.sql')]
 assert parts[0]==parts[1]==parts[2];sql=parts[0];r['function_sha256']=hashlib.sha256(sql.encode()).hexdigest();(out/'function.sql').write_text(sql);save()
 c=psycopg2.connect(host='127.0.0.1',port=18763,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=60000 -c lock_timeout=2000',application_name='r485-admission-compile')
 try:
  with c.cursor() as q:
   q.execute("SELECT current_setting('pg_raft.node_id')::int,current_setting('data_directory'),partdist.pg_raft_node_identity_status()");n,d,ident=q.fetchone();assert n==63 and d==str(root/'node63') and ident['state']=='not_admitted'
   q.execute("SELECT pg_get_functiondef('shardpg.add_node(text,integer)'::regprocedure)");before=q.fetchone()[0];r['before_sha256']=hashlib.sha256(before.encode()).hexdigest();save()
   q.execute('SET LOCAL citus.enable_ddl_propagation=off');q.execute(sql)
   q.execute("SELECT pg_get_functiondef('shardpg.add_node(text,integer)'::regprocedure)");new=q.fetchone()[0];assert 'node admission paused at stable membership catch-up' in new and 'sync_node_metadata' in new
  c.rollback();r['rollback_returned']=True;save()
  with c.cursor() as q:q.execute("SELECT pg_get_functiondef('shardpg.add_node(text,integer)'::regprocedure)");assert q.fetchone()[0]==before
  c.rollback();r['passed']=True
 finally:c.close()
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:r['finished']=time.time();save()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
