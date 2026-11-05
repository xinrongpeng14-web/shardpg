"""Resume the real failed STAGING admission without replacing its baseline.
Inject ERROR after receipt/hardstate and backend exit after hardstate/ACTIVE.
All calls use the original invitation. Backend exits and simulated errors
are not power-loss tests; post-restart physical acceptance follows separately.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r129/result.json').read_text())['passed']
out=root/'evidence/learner-admission-faults-r129';out.mkdir(exist_ok=False)
invitation='3cc21a22-0526-497b-83e7-1a530e7d4ef3'
r={'scope':__doc__,'invitation':invitation,'calls':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def connect():
 c=psycopg2.connect(host='127.0.0.1',port=18751,user='postgres',dbname='postgres',
  passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=180000 -c lock_timeout=2000',
  application_name='r129-learner-admission-faults');c.autocommit=True;return c
def execute(c,s,args=()):
 x={'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint,'text':str(e)};raise
 finally:x['seconds']=time.time()-x['at'];save()
def sql(s,args=()):
 c=connect()
 try:return execute(c,s,args)
 finally:c.close()
def frozen_files():
 names=('pg_raft_durable_log.102012','pg_raft_learner_baseline.102012','pg_raft_learner_stage.102012')
 return {n:hashlib.sha256((root/'node51'/n).read_bytes()).hexdigest() for n in names}
def identity():return sql('SELECT partdist.pg_raft_local_incarnation_status(102012)')[0][0]
try:
 r['original_identity']=identity();assert r['original_identity']['state']=='staging'
 r['original_files']=frozen_files()
 r['existing_shard_identity']=sql('SELECT to_jsonb(i) FROM partdist.shard_identity i WHERE global_shard_id=102013')
 r['receipt_status']=sql('SELECT partdist.pg_raft_group_learner_admission_status(102012,3,%s::uuid)',(invitation,))[0][0]
 assert r['receipt_status']['state']=='admission_recorded'
 try:
  sql("SELECT partdist.pg_raft_group_learner_admission_status(102012,3,'11111111-1111-4111-8111-111111111111')")
  raise AssertionError('different invitation was accepted')
 except psycopg2.Error as e:assert e.pgcode=='22023'
 assert frozen_files()==r['original_files']
 for point in (1,2,4,5):
  c=connect()
  try:
   execute(c,f'SET pg_raft.test_learner_admission_fault={point}')
   execute(c,'SELECT partdist.pg_raft_group_admit_learner(102012,3,%s::uuid)',(invitation,))
   raise AssertionError(f'fault point {point} returned success')
  except psycopg2.Error as e:
   if point in (1,2):assert e.pgcode=='58030' and 'injected learner admission failure' in str(e)
   else:assert e.pgcode in (None,'08006','57P01') and c.closed
  finally:c.close()
  ident=identity();r.setdefault('states_after_fault',{})[point]=ident;save()
  if point!=5:
   assert ident==r['original_identity'] and frozen_files()==r['original_files']
   assert not sql('SELECT partdist.pg_raft_group_lifetime_status(102012)')[0][0]['present']
  else:
   assert ident['state']=='active' and ident['local_incarnation']==r['original_identity']['local_incarnation']
   assert ident['authorization_index']==r['original_identity']['authorization_index']
   assert hashlib.sha256((root/'node51/pg_raft_learner_baseline.102012').read_bytes()).hexdigest()==r['original_files']['pg_raft_learner_baseline.102012']
 # Exercise the product preparation entry that used to restage/reimport.
 r['resumed_storage']=sql('SELECT partdist.prepare_learner_storage(102012,3,%s::uuid)',(invitation,))[0][0]
 assert r['resumed_storage']['state']=='previously_admitted_storage'
 assert sql('SELECT to_jsonb(i) FROM partdist.shard_identity i WHERE global_shard_id=102013')==r['existing_shard_identity']
 assert sql("SELECT current_setting('pg_raft.test_learner_admission_fault')")[0][0]=='0'
 r['membership']=sql('SELECT partdist.pg_raft_membership_status(102012)')[0][0]
 assert not r['membership']['local_voter'] and r['membership']['committed_voters']==[3,49] and r['membership']['learners']==[51]
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save()
 p=root/'node51/server.log'
 with p.open('rb') as f:f.seek(max(0,p.stat().st_size-200000));(out/'failure-node51.log').write_bytes(f.read())
 raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
