"""Execute the production JSON proof predicates using real archived observations.
This is SQL-policy regression, not a new cluster-fault or persistence test.
The predicates are extracted from C, so the test exercises deployed policy text.
"""
import ast,copy,hashlib,json,pathlib,re,socket
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
proof_result=json.loads((root/'evidence/peer-warning-recovery-r152-r2/result.json').read_text());assert proof_result['passed']
out=root/'evidence/peer-proof-policy-r152';out.mkdir(exist_ok=False)
r={'scope':__doc__,'cases':[]}
source_path=pathlib.Path('/source/pg-raft-src/src/raft_consensus.c')
source=source_path.read_text();r['policy_source']=str(source_path);r['policy_source_sha256']=hashlib.sha256(source.encode()).hexdigest();r['scope_note']='Current workspace SQL predicates executed on PostgreSQL; does not assert this C revision is installed.'
a=source.index('reconcile_handover_warning(FunctionCallInfo');b=source.index('PG_FUNCTION_INFO_V1(pg_raft_group_reconcile_handover_warning);',a);source=source[a:b]
def literals(s):return ''.join(ast.literal_eval(x) for x in re.findall(r'"(?:[^"\\]|\\.)*"',s))
a=source.index('"SELECT $2->>\'warning\' IS NULL');b=source.index('3,types,args,NULL,false,1)',a)
clean=literals(source[a:b])
a=source.index('if (SPI_execute_with_args(psprintf(')+len('if (SPI_execute_with_args(psprintf(');b=source.index('            images ?\n',a)
common=literals(source[a:b]).replace('%s','')
assert '%s' not in common and '$1' in common and '$2' in clean
r['clean_predicate']=clean;r['comparison_predicate']=common
c=psycopg2.connect(host='127.0.0.1',port=18732,dbname='postgres',user='postgres',passfile=str(root/'pgpass'),connect_timeout=30,options='-c statement_timeout=30000');c.autocommit=True
try:
 with c.cursor() as q:
  q.execute('PREPARE r152_clean(jsonb,jsonb,int4) AS '+clean)
  q.execute('PREPARE r152_equal(jsonb,jsonb,int4) AS '+common)
  for filename in sorted((root/'evidence/peer-warning-recovery-r152-r2').glob('*-proof.json')):
   proof=json.loads(filename.read_text());local=proof['local'];remote=proof['peers'][0];node=remote['recovery']['local_node']
   def check(name,changed,expected):
    args=(json.dumps(local),json.dumps(changed),node)
    q.execute('EXECUTE r152_clean(%s,%s,%s)',args);ok=q.fetchone()[0] is True
    q.execute('EXECUTE r152_equal(%s,%s,%s)',args);failures=json.loads(q.fetchone()[0])
    actual=ok and failures==[];assert actual==expected,(name,ok,failures)
    r['cases'].append({'proof':filename.name,'case':name,'accepted':actual,'failed_checks':failures})
   check('original clean follower',remote,True)
   for field,value in [('warning',local['warning']),('warning','unknown warning'),('checkpoint',remote['checkpoint']-1),('fingerprint',{}),('schema',{})]:
    x=copy.deepcopy(remote);x[field]=value;check('mutated '+field,x,False)
   for field,value in [('local_node',999),('role','leader'),('local_recovery_verified',False),('baseline_incarnation_verified',False),('rdl_config_verified',False),('physical_plsn',0),('journal_commit_index',0),('verified_commit_index',0),('config_index',0),('config_term',0),('current_term',0),('group_id',999),('generation',0),('cluster_uuid','foreign'),('committed_voters',[node])]:
    x=copy.deepcopy(remote);x['recovery'][field]=value;check('mutated recovery '+field,x,False)
   for field in ('warning','checkpoint','fingerprint','schema','recovery'):
    x=copy.deepcopy(remote);x.pop(field);check('missing '+field,x,False)
  q.execute('DEALLOCATE r152_clean');q.execute('DEALLOCATE r152_equal')
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:c.close();(out/'result.json').write_text(json.dumps(r,indent=2))
print(json.dumps({'passed':r.get('passed',False),'cases':len(r['cases']),'evidence':str(out)}))
