"""Decompose function-definition, ACL and extension-dependency differences.
This observes only pg catalogs; no node or metadata modification is issued.
"""
import hashlib,json,os,pathlib,socket,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/compare-node65-compat-r509/result.json').read_text());assert prior.get('error')
out=root/'evidence/diagnose-node65-schema-r510';out.mkdir(exist_ok=False)
r={'scope':__doc__,'started':time.time(),'nodes':{}}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str));p.replace(out/'result.json')
sigs=('partdist.partwal_verify_and_sync_record(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea)', 'partdist.append_readonly_terminal(oid,bigint,bytea,bigint,boolean)', 'partdist.dtx_refresh_required(bigint)','partdist.prepared_branch_decision(oid,bigint,bigint)','shardpg.add_node(text,integer)')
try:
 save()
 for n,port in ((1,18732),(2,18733),(3,18734),(47,18747),(64,18764),(65,18765)):
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=30000',application_name='r510-function-compat');c.autocommit=True
  try:
   with c.cursor() as q:
    q.execute("SELECT current_setting('pg_raft.node_id')::int,current_setting('data_directory')");assert q.fetchone()==(n,str(root/f'node{n}'))
    items={}
    for sig in sigs:
     q.execute("""SELECT pg_get_functiondef(p.oid),pg_get_userbyid(p.proowner),p.proacl::text,p.prosecdef,p.provolatile,p.proparallel,p.proconfig,pg_get_function_result(p.oid),
       coalesce((SELECT array_agg(e.extname ORDER BY e.extname) FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid WHERE d.classid='pg_proc'::regclass AND d.objid=p.oid AND d.refclassid='pg_extension'::regclass AND d.deptype='e'),'{}'::name[])
       FROM pg_proc p WHERE p.oid=to_regprocedure(%s)""",(sig,));v=q.fetchone();assert v is not None,(n,sig)
     items[sig]={'definition_sha256':hashlib.sha256(v[0].encode()).hexdigest(),'owner':v[1],'acl':v[2],'secdef':v[3],'volatility':v[4],'parallel':v[5],'config':v[6],'returns':v[7],'extension':v[8]}
    r['nodes'][str(n)]=items;save()
  finally:c.close()
 r['complete']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:r['finished']=time.time();save()
print(json.dumps({'complete':r.get('complete',False),'evidence':str(out)}))
