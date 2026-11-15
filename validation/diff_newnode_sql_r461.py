"""Record function-definition differences before considering new-node SQL updates."""
import difflib,json,pathlib,socket,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/compare-newnode-sql-r460/result.json').read_text())['complete']
out=root/'evidence/diff-newnode-sql-r461';out.mkdir(exist_ok=False)
r={'functions':{},'scope':__doc__}
sigs=['partdist.drop_local_replicas(integer,bigint[],text[])','partdist.prepared_branch_decision(oid,bigint,bigint)']
try:
 for sig in sigs:
  defs={}
  for node,port in ((1,18732),(2,18733),(3,18734),(47,18747),(64,18764)):
   c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=60000',application_name='r461-sql-differences')
   try:
    with c.cursor() as q:q.execute('SELECT pg_get_functiondef(%s::regprocedure)',(sig,));defs[node]=q.fetchone()[0]
   finally:c.close()
  assert defs[1]==defs[2]==defs[3]==defs[47]
  name=sig.split('.')[1].split('(')[0]
  (out/(name+'-voter.sql')).write_text(defs[3]);(out/(name+'-node64.sql')).write_text(defs[64])
  diff=''.join(difflib.unified_diff(defs[64].splitlines(True),defs[3].splitlines(True),fromfile='node64',tofile='voter'))
  (out/(name+'.diff')).write_text(diff)
  r['functions'][sig]={'all_voters_agree':True,'node64_equal':defs[64]==defs[3],'diff_file':name+'.diff'}
 r['complete']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:(out/'result.json').write_text(json.dumps(r,indent=2))
print(json.dumps(r))
