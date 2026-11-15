"""Install the reviewed add_node definition on only five disposable test nodes.
Each node is updated in a local transaction with Citus propagation disabled.
No shared installation files, business data, members or other PGDATA are edited.
A missing COMMIT reply is recorded as unknown; never repeat without inspection.
"""
import hashlib,json,os,pathlib,socket,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/repeat-admit-node64-r482/result.json').read_text())['passed']
prior=json.loads((root/'evidence/compile-admission-r485/result.json').read_text());assert prior['passed']
original=json.loads((root/'evidence/prepare-node64-r459/result.json').read_text())['identity']
key=json.loads((root/'evidence/resume-admit-node64-r479/result.json').read_text())['operation_key']
out=root/'evidence/install-admission-r486';out.mkdir(exist_ok=False)
r={'scope':__doc__,'started':time.time(),'nodes':{}}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str));p.replace(out/'result.json')
def extract(p):
 s=p.read_text();a=s.index('CREATE OR REPLACE FUNCTION shardpg.add_node(p_host text,p_port integer)');b=s.index('END $fn$;',a)+len('END $fn$;');return s[a:b]
def connect(port):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=60000 -c lock_timeout=2000',application_name='r486-test-sql-update');return c
def getfunc(q):
 q.execute("SELECT pg_get_functiondef(p.oid),pg_get_userbyid(p.proowner),p.proacl::text,p.prosecdef,p.provolatile,p.proparallel,p.proconfig,pg_get_function_result(p.oid),(SELECT e.extname FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid WHERE d.classid='pg_proc'::regclass AND d.objid=p.oid AND d.refclassid='pg_extension'::regclass AND d.deptype='e') FROM pg_proc p WHERE p.oid='shardpg.add_node(text,integer)'::regprocedure");return q.fetchone()
nodes=((1,18732),(2,18733),(3,18734),(47,18747),(64,18764));old={};cs={}
try:
 save();sqls=[extract(pathlib.Path('/source/pg-partdist-src/sql')/n) for n in ('node_admission.sql','pg_partdist--1.0.sql','scale_operations.sql')]
 assert sqls[0]==sqls[1]==sqls[2] and hashlib.sha256(sqls[0].encode()).hexdigest()==prior['function_sha256']
 sql=sqls[0];r['function_sha256']=prior['function_sha256'];(out/'new-function.sql').write_text(sql);save()
 for n,p in nodes:
  c=connect(p);cs[n]=c
  with c.cursor() as q:
   q.execute("SELECT current_setting('pg_raft.node_id')::int,current_setting('data_directory'),partdist.pg_raft_node_identity_status(),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")
   node,data,ident,prepared,pending,coord,vacu=q.fetchone();assert node==n and data==str(root/f'node{n}') and ident['node_id']==n and ident['state']=='active'
   assert ident['cluster_uuid']==original['cluster_uuid'] and vacu=='on'
   assert (prepared,pending,coord)==(0,0,0),(n,prepared,pending,coord)
   q.execute("SELECT count(*) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state IN ('active','idle in transaction') AND (lower(query) LIKE '%shardpg.add_node(%' OR lower(query) LIKE '%shardpg.remove_node(%' OR lower(query) LIKE '%shardpg.switch_replica_move(%' OR lower(query) LIKE '%shardpg.prepare_replica_move(%' OR lower(query) LIKE '%shardpg.cleanup_replica_move(%')")
   assert q.fetchone()==(0,),f'node {n} has an active scale request'
   if n==1:
    q.execute("SELECT confirmed_stage,outcome FROM partdist.scale_operation WHERE operation_key=%s",(key,));assert q.fetchall()==[('complete','confirmed')]
   before=getfunc(q);old[n]=before
   r['nodes'][str(n)]={'identity':ident,'previous_sha256':hashlib.sha256(before[0].encode()).hexdigest(),'metadata':before[1:],'commit_started':False,'commit_returned':False}
  c.rollback();save()
 assert all(old[n]==old[1] for n,_ in nodes),'existing function definitions or permissions differ'
 (out/'previous-function.sql').write_text(old[1][0]);save()
 for n,p in nodes:
  c=cs[n];state=r['nodes'][str(n)]
  with c.cursor() as q:
   assert getfunc(q)==old[n],f'node {n} changed since precheck'
   q.execute('SET LOCAL citus.enable_ddl_propagation=off');q.execute("SELECT current_setting('citus.enable_ddl_propagation')");assert q.fetchone()==('off',)
   q.execute(sql);new=getfunc(q)
   assert 'node admission paused at stable membership catch-up' in new[0] and new[1:]==old[n][1:]
  state['commit_started']=True;save();c.commit();state['commit_returned']=True;save()
  with c.cursor() as q:
   after=getfunc(q);assert after==new
  c.rollback();state['verified_sha256']=hashlib.sha256(after[0].encode()).hexdigest();save()
 assert len({r['nodes'][str(n)]['verified_sha256'] for n,_ in nodes})==1
 r['passed']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:
 r['finished']=time.time();save()
 for c in cs.values():c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
