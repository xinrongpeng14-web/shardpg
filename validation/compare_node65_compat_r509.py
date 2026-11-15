"""Compare new node65 with live fixture voters before any admission request.
Compares production SQL function definitions/attributes/dependencies and the
listed core table shapes; does not prove arbitrary C ABI/protocol compatibility.
"""
import hashlib,json,os,pathlib,socket,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/prepare-node65-r507/result.json').read_text())['passed']
out=root/'evidence/compare-node65-compat-r509';out.mkdir(exist_ok=False)
r={'scope':__doc__,'started':time.time(),'nodes':{}}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str));p.replace(out/'result.json')
def digest(x):return hashlib.sha256(json.dumps(x,sort_keys=True,ensure_ascii=False,default=str,separators=(',',':')).encode()).hexdigest()
try:
 save()
 for n,port in ((1,18732),(2,18733),(3,18734),(47,18747),(64,18764),(65,18765)):
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=60000 -c lock_timeout=2000',application_name='r509-schema-compatibility');c.autocommit=True
  try:
   with c.cursor() as q:
    q.execute("SELECT current_setting('pg_raft.node_id')::int,current_setting('data_directory'),current_setting('shardpg.first_shard_coordinator'),partdist.pg_raft_node_identity_status()");nid,data,vacu,identity=q.fetchone();assert nid==n and data==str(root/f'node{n}') and vacu=='on'
    assert identity['node_id']==n and identity['state']==('not_admitted' if n==65 else 'active')
    q.execute("""SELECT n.nspname,p.proname,pg_get_function_identity_arguments(p.oid),pg_get_functiondef(p.oid),pg_get_userbyid(p.proowner),p.proacl::text,p.prosecdef,p.provolatile,p.proparallel,p.proconfig,
      coalesce((SELECT array_agg(e.extname ORDER BY e.extname) FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid WHERE d.classid='pg_proc'::regclass AND d.objid=p.oid AND d.refclassid='pg_extension'::regclass AND d.deptype='e'),'{}'::name[])
      FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
      WHERE n.nspname IN ('partdist','shardpg') AND p.prokind IN ('f','p') ORDER BY 1,2,3""")
    funcs={schema+'.'+name+'('+args+')':digest(v) for schema,name,args,*v in q.fetchall()}
    q.execute("SELECT extname,extversion FROM pg_extension WHERE extname IN ('citus','pg_raft','pg_partdist') ORDER BY 1");versions=q.fetchall()
    tables={}
    for table in ('partdist.node_map','partdist.raft_log','partdist.dtx_outcome','partdist.dtx_outcome_replay','partdist.dtx_coord_tx','partdist.dtx_coord_branch','partdist.scale_operation','partdist.node_admission_intent','partdist.scale_operation_change'):
     q.execute("SELECT a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull,pg_get_expr(d.adbin,d.adrelid) FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum WHERE a.attrelid=to_regclass(%s) AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum",(table,));columns=q.fetchall()
     assert columns,(n,table,'missing required table')
     q.execute("SELECT contype,pg_get_constraintdef(oid,true) FROM pg_constraint WHERE conrelid=to_regclass(%s) ORDER BY 1,2",(table,));constraints=q.fetchall()
     tables[table]={'exists':bool(columns),'sha256':digest([columns,constraints])}
    r['nodes'][str(n)]={'identity':identity,'versions':versions,'functions':funcs,'tables':tables};save()
  finally:c.close()
 base=r['nodes']['1'];known={'partdist.r52_runtime_diagnostic()','partdist.r60_runtime_diagnostic()','partdist.r64_runtime_diagnostic()','partdist.r61_lock_after(integer, boolean)','partdist.r61_lock_before(integer, boolean)'}
 r['differences']={}
 for n in ('2','3','47','64','65'):
  other=r['nodes'][n];a=base['functions'];b=other['functions'];missing=sorted(a.keys()-b.keys());extra=sorted(b.keys()-a.keys());changed=sorted(k for k in a.keys()&b.keys() if a[k]!=b[k]);table_diff=sorted(k for k in base['tables'] if base['tables'][k]!=other['tables'][k])
  r['differences'][n]={'missing':missing,'extra':extra,'changed':changed,'table_differences':table_diff,'versions_equal':base['versions']==other['versions']}
  assert not (set(missing+extra)-known) and not changed and not table_diff and base['versions']==other['versions'],(n,r['differences'][n])
 r['passed']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:r['finished']=time.time();save()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
