"""Revalidate the single committed-read outcome path under a real replay-row lock.
Only fixed function definitions are installed, per node with Citus DDL
propagation disabled. The negative cache-corruption check is transaction-local
and rolled back; no decision, descriptor, vote or recovery cursor is repaired.
"""
import hashlib,json,pathlib,re,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/business-vacu-r161-resume/result.json').read_text())['passed']
assert json.loads((root/'evidence/park-retired-r165/result.json').read_text())['passed']
assert json.loads((root/'evidence/inquiry-latency-r165/result.json').read_text())['passed'] is False
# These known outcomes predate node47 admission. Run this serialized repair
# while passive control catch-up continues; it does not require a new voter.
out=root/'evidence/outcome-read-lock-r166';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'installed_nodes':[]};connections=[];lockers=[]
ports={1:18732,2:18733,3:18734,47:18747,51:18751}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def connect(n,label):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',
  passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=90000 -c lock_timeout=500',application_name='r162-outcome-'+label)
 c.autocommit=True;connections.append(c);return c
def sql(c,s,args=()):
 x={'pid':c.get_backend_pid(),'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:x['seconds']=time.time()-x['at'];save()
def lock_replay(n):
 c=connect(n,'locker');lockers.append(c);sql(c,'BEGIN')
 assert len(sql(c,'SELECT plsn FROM partdist.dtx_outcome_replay WHERE coord_gsid=102012 FOR UPDATE'))==1
 return c
def release(c):
 sql(c,'ROLLBACK');lockers.remove(c);c.close()
try:
 source=pathlib.Path('/source/pg-partdist-src/sql/dtx_outcomes.sql').read_text()
 definition=re.search(r'CREATE OR REPLACE FUNCTION partdist\.dtx_peek\(.*?END \$fn\$;',source,re.S).group()
 r['definition_sha256']=hashlib.sha256(definition.encode()).hexdigest();save()
 for n in ports:
  c=connect(n,'install')
  sql(c,'BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+definition+'\nCOMMIT;')
  actual=sql(c,"SELECT pg_get_functiondef('partdist.dtx_peek(bigint,bigint)'::regprocedure)")[0][0]
  assert 'transaction outcome does not match its committed descriptor and ParWAL' in actual
  r['installed_nodes'].append(n);save();c.close()
 r['proofs']={}
 for n in (3,51):
  c=connect(n,'new-reader')
  before=sql(c,'SELECT to_jsonb(o) FROM partdist.dtx_outcome o WHERE dtxid=110593')[0][0]
  identity=sql(c,'SELECT partdist.pg_raft_registered_node_identity(%s)',(n,))[0][0]
  identity={k:identity[k] for k in ('cluster_uuid','node_id','system_identifier','incarnation')}
  locker=lock_replay(n)
  assert sql(c,'SELECT * FROM partdist.dtx_peek_identity(%s::jsonb,102012,110593)',(json.dumps(identity),))==[(1,3300002)]
  assert sql(c,'SELECT * FROM partdist.dtx_peek(102012,106498)')==[(2,0)]
  # No terminal locator exists for this ID. The ordinary replay still waits;
  # a busy projection is never interpreted as an ABORT or authoritative absence.
  try:
   sql(c,'SELECT * FROM partdist.dtx_peek(102012,9000000000000000)')
   raise AssertionError('missing outcome silently skipped required replay')
  except psycopg2.Error as e:assert e.pgcode=='55P03'
  release(locker);assert sql(c,'SELECT 1')==[(1,)]
  assert sql(c,'SELECT * FROM partdist.dtx_peek(102012,9000000000000000)')==[]
  # Inject only into this transaction's SQL projection. Committed durable
  # bytes must reject a false timestamp even when that SQL row is visible.
  sql(c,'BEGIN')
  sql(c,'UPDATE partdist.dtx_outcome SET commit_ts=commit_ts+1 WHERE dtxid=110593')
  try:
   sql(c,'SELECT * FROM partdist.dtx_peek(102012,110593)')
   raise AssertionError('SQL cache timestamp was accepted without exact log proof')
  except psycopg2.Error as e:assert e.pgcode=='XX001'
  finally:sql(c,'ROLLBACK')
  # The single guarded descriptor read must itself reject a locator beyond
  # its committed physical prefix, without a separate committed_plsn query.
  sql(c,'BEGIN')
  sql(c,'UPDATE partdist.dtx_outcome SET decided_plsn=9223372036854775806 WHERE dtxid=110593')
  try:
   sql(c,'SELECT * FROM partdist.dtx_peek(102012,110593)')
   raise AssertionError('future SQL locator escaped the committed range check')
  except psycopg2.Error as e:
   assert e.pgcode=='XX001' and 'exceeds committed physical history' in e.diag.message_primary
  finally:sql(c,'ROLLBACK')
  after=sql(c,'SELECT to_jsonb(o) FROM partdist.dtx_outcome o WHERE dtxid=110593')[0][0]
  assert after==before
  assert sql(c,'SELECT * FROM partdist.dtx_peek(102012,110593)')==[(1,3300002)]
  r['proofs'][n]={'before':before,'after':after,'identity':identity};save()
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 for c in lockers:
  if not c.closed:
   try:sql(c,'ROLLBACK')
   finally:c.close()
 for c in connections:c.close()
 for n in (3,51):
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-160000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
