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
prior=json.loads((root/'evidence/learner-admission-faults-r129/result.json').read_text())
assert prior.get('error') and set(prior['states_after_fault'])=={'1','2','4','5'}
assert prior['states_after_fault']['5']['state']=='active'
out=root/'evidence/learner-admission-faults-r129-resume';out.mkdir(exist_ok=False)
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
 r['prior_fault_evidence']='learner-admission-faults-r129'
 r['original_identity']=prior['original_identity']
 r['original_files']=prior['original_files']
 r['existing_shard_identity']=prior['existing_shard_identity']
 assert identity()==prior['states_after_fault']['5']
 assert hashlib.sha256((root/'node51/pg_raft_learner_baseline.102012').read_bytes()).hexdigest()==r['original_files']['pg_raft_learner_baseline.102012']
 # Exercise the product preparation entry that used to restage/reimport.
 deadline=time.monotonic()+600
 while True:
  try:
   r['resumed_storage']=sql('SELECT partdist.prepare_learner_storage(102012,3,%s::uuid)',(invitation,))[0][0]
   break
  except psycopg2.Error as e:
   if e.pgcode not in ('55P03','57014'):raise
   assert time.monotonic()<deadline,'original admission continuation did not converge';time.sleep(5)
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
