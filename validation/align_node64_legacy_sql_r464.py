"""Align two legacy function definitions on the new, not-admitted fixture node.
This is an explicit SQL upgrade step, not a product add operation or a proof of
general version compatibility. Citus DDL propagation is disabled locally.
"""
import hashlib,json,pathlib,socket,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/prepare-node64-r459/result.json').read_text())['passed']
assert json.loads((root/'evidence/precheck-node64-r463/result.json').read_text())['passed']
assert json.loads((root/'evidence/diff-newnode-sql-r461/result.json').read_text())['complete']
out=root/'evidence/align-node64-legacy-sql-r464';out.mkdir(exist_ok=False)
r={'scope':__doc__,'started':time.time(),'commit_started':False,'commit_returned':False,'functions':{}}
def save(): (out/'result.json').write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str))
def connect(port):return psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r464-target-sql-upgrade')
def readfn(c,sig):
 with c.cursor() as q:
  q.execute("SELECT pg_get_functiondef(p.oid),pg_get_userbyid(p.proowner),p.proacl::text,p.prosecdef,p.provolatile,p.proparallel,p.proconfig FROM pg_proc p WHERE p.oid=%s::regprocedure",(sig,));return q.fetchone()
def sha(s):return hashlib.sha256(s.encode()).hexdigest()
sigs=['partdist.drop_local_replicas(integer,bigint[],text[])','partdist.prepared_branch_decision(oid,bigint,bigint)']
cs={}
try:
 save()
 for n,p in ((1,18732),(2,18733),(3,18734),(47,18747),(64,18764)):
  cs[n]=connect(p);cs[n].autocommit=True
  with cs[n].cursor() as q:
   q.execute("SELECT current_setting('pg_raft.node_id')::int,current_setting('data_directory')");assert q.fetchone()==(n,str(root/f'node{n}'))
 with cs[64].cursor() as q:
  q.execute('SELECT partdist.pg_raft_node_identity_status(),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)')
  ident,native,pending,coord=q.fetchone();assert ident['node_id']==64 and ident['state']=='not_admitted' and (native,pending,coord)==(0,0,0)
  r['identity']=ident
 with cs[1].cursor() as q:
  q.execute('SELECT (SELECT count(*) FROM partdist.node_map WHERE node_id=64),(SELECT count(*) FROM pg_dist_node WHERE nodeport=18764)');assert q.fetchone()==(0,0)
 evidence=root/'evidence/diff-newnode-sql-r461'
 for sig in sigs:
  name=sig.split('.')[1].split('(')[0]
  voter=(evidence/(name+'-voter.sql')).read_text();target=(evidence/(name+'-node64.sql')).read_text()
  vals=[readfn(cs[n],sig) for n in (1,2,3,47)]
  assert all(v==vals[0] for v in vals) and vals[0][0]==voter
  actual=readfn(cs[64],sig);assert actual[0]==target and actual[1:]==vals[0][1:]
  assert 'pg_raft_group_committed_prepare_candidates' not in voter
  r['functions'][sig]={'previous_sha256':sha(target),'expected_sha256':sha(voter),'metadata':actual[1:]}
  (out/(name+'-before.sql')).write_text(target);(out/(name+'-upgrade.sql')).write_text(voter)
 save()
 cs[64].autocommit=False
 with cs[64].cursor() as q:
  q.execute("SET LOCAL citus.enable_ddl_propagation=off")
  for sig in sigs:
   name=sig.split('.')[1].split('(')[0]
   q.execute((out/(name+'-upgrade.sql')).read_text())
  for sig in sigs:
   actual=readfn(cs[64],sig);assert sha(actual[0])==r['functions'][sig]['expected_sha256'] and list(actual[1:])==list(r['functions'][sig]['metadata'])
 r['commit_started']=True;save();cs[64].commit();r['commit_returned']=True;save()
 for sig in sigs:
  actual=readfn(cs[64],sig);assert sha(actual[0])==r['functions'][sig]['expected_sha256']
 r['passed']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:
 r['finished']=time.time();save()
 for c in cs.values():c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
