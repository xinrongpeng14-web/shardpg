"""Compare function definitions of prepared node64 to existing fixture voters.
No membership change or business writes. The expected node64 is not admitted.
"""
import hashlib,json,pathlib,socket,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/align-node64-legacy-sql-r464/result.json').read_text())['passed']
out=root/'evidence/compare-newnode-sql-r465';out.mkdir(exist_ok=False)
result={'scope':__doc__,'nodes':{}}
def save(): (out/'result.json').write_text(json.dumps(result,indent=2,ensure_ascii=False))
def digest(s):return hashlib.sha256(s.encode()).hexdigest()
try:
 for node,port in ((1,18732),(2,18733),(3,18734),(47,18747),(64,18764)):
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=60000 -c lock_timeout=2000',application_name='r465-sql-compatibility')
  try:
   with c.cursor() as q:
    q.execute("SELECT current_setting('pg_raft.node_id')::int,current_setting('data_directory'),current_setting('shardpg.first_shard_coordinator')")
    ident=q.fetchone();assert ident==(node,str(root/f'node{node}'),'on'),ident
    q.execute("SELECT n.nspname,p.proname,pg_get_function_identity_arguments(p.oid),pg_get_functiondef(p.oid) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname IN ('partdist','shardpg') AND p.prokind IN ('f','p') ORDER BY 1,2,3")
    funcs={'.'.join([schema,name])+'('+args+')':digest(defn) for schema,name,args,defn in q.fetchall()}
    q.execute("SELECT extname,extversion FROM pg_extension WHERE extname IN ('citus','pg_raft','pg_partdist') ORDER BY 1")
    versions=q.fetchall()
    result['nodes'][str(node)]={'identity':ident,'function_count':len(funcs),'versions':versions,'functions':funcs}
    save()
  finally:c.close()
 base=result['nodes']['3'];result['differences']={}
 for node in ('1','2','47','64'):
  other=result['nodes'][node];a=base['functions'];b=other['functions']
  result['differences'][node]={'missing':sorted(a.keys()-b.keys()),'extra':sorted(b.keys()-a.keys()),'changed':sorted(k for k in a.keys()&b.keys() if a[k]!=b[k]),'versions_equal':base['versions']==other['versions']}
 result['exact_match']=all(not any(v[k] for k in ('missing','extra','changed')) and v['versions_equal'] for v in result['differences'].values())
 result['complete']=True
except BaseException as e:
 result['error']=repr(e);result['traceback']=traceback.format_exc();raise
finally:save()
print(json.dumps({'complete':result.get('complete',False),'exact_match':result.get('exact_match',False),'difference_counts':{n:{k:len(v[k]) for k in ('missing','extra','changed')} for n,v in result.get('differences',{}).items()},'evidence':str(out)}))
