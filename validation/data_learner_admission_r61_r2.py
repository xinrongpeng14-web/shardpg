"""Actual data learner activation and automatic restart recovery; voting/route/source cleanup stay unchanged."""
import hashlib,json,pathlib,socket,subprocess,time,uuid
import psycopg2
from psycopg2 import sql as ps
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/data-learner-stage-r53/result.json').read_text());assert prior['passed']
out=root/'evidence/data-learner-admission-r61-r2';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]};gid=102012;request=prior['request']
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def connect(auto=True):
 c=psycopg2.connect(host='127.0.0.1',port=18734,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=120000 -c lock_timeout=1000 -c citus.override_table_visibility=false',application_name='r61-learner-admission');c.autocommit=auto;return c
def query(q,a=(),auto=True):
 c=connect(auto);item={'sql':q,'args':a};start=time.monotonic()
 try:
  with c.cursor() as cur:
   cur.execute(q,a) if a else cur.execute(q);value=cur.fetchall() if cur.description else None
  item['result']=value;return value
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:c.close();item['seconds']=time.monotonic()-start;r['calls'].append(item);save()
def other_data():
 c=connect();data={}
 try:
  with c.cursor() as q:
   q.execute('SELECT si.global_shard_id,si.local_oid,si.relfilenode,n.nspname,c.relname FROM partdist.shard_identity si JOIN pg_class c ON c.oid=si.local_oid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE si.global_shard_id<>%s ORDER BY 1',(gid,));rows=q.fetchall()
   for g,oid,filenode,ns,name in rows:
    q.execute(ps.SQL("SELECT count(*),md5(coalesce(jsonb_agg(to_jsonb(t) ORDER BY t::text)::text,'[]')) FROM {} AS t").format(ps.Identifier(ns,name)))
    data[str(g)]={'oid':oid,'filenode':filenode,'data':q.fetchone()}
 finally:c.close()
 return data

assert json.loads((root/'evidence/upgrade-lock-acquire-r61/result.json').read_text())['passed']
assert json.loads((root/'evidence/learner-baseline-component-r59/result.json').read_text())['passed']
q='SELECT partdist.pg_raft_group_admit_learner(%s,%s,%s::uuid)'
def state():return query('SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0]
def admit():
 end=time.monotonic()+150
 while True:
  try:return query(q,(gid,2,request))[0][0]
  except psycopg2.Error as e:
   if e.pgcode not in ('55P03','57014','08006') or time.monotonic()>=end:raise
   time.sleep(2)
try:
 r['previous_failure']=json.loads((root/'evidence/data-learner-admission-r61/result.json').read_text()); assert r['previous_failure']['calls'][-1]['error']['code']=='55P03'
 r['before']=other_data();assert query('SELECT partdist.pg_raft_local_incarnation_status(%s)',(gid,))[0][0]['state']=='staging'
 try:query(q,(gid,2,request),False);raise AssertionError('explicit transaction accepted')
 except psycopg2.Error as e:assert e.pgcode=='25001'
 r['first']=admit();assert r['first']['state']=='learner_admitted' and not r['first']['already_admitted'] and not r['first']['voting_granted_by_this_operation']
 r['repeat']=admit();assert r['repeat']['already_admitted']
 r['identity']=query('SELECT partdist.pg_raft_local_incarnation_status(%s)',(gid,))[0][0];assert r['identity']['state']=='active' and r['identity']['authorization_group_id']==gid and r['identity']['local_incarnation']==1
 r['membership']=state();assert r['membership']['committed_voters']==[2] and r['membership']['learners']==[3] and not r['membership']['local_voter']
 r['receipt_hash']=hashlib.sha256((root/f'node3/pg_raft_learner_baseline.{gid}').read_bytes()).hexdigest()
 for name in ('pg_raft_seen','pg_raft_hardstate','pg_raft_durable_log'):assert (root/f'node3/{name}.{gid}').is_file()
 try:query(q,(gid,2,str(uuid.uuid4())));raise AssertionError('foreign UUID accepted')
 except psycopg2.Error as e:assert e.pgcode=='22023'
 assert query('SELECT count(*) FROM pg_prepared_xacts')[0][0]==0
 for action in ('stop','start'):
  args=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),'/work/pg-install/bin/pg_ctl','-D',str(root/'node3'),'-w','-t','60']+(['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node3/server.log'),'start'])
  p=subprocess.run(args,capture_output=True,text=True,timeout=70);(out/(action+'.log')).write_text(p.stdout+p.stderr);assert p.returncode==0
 deadline=time.monotonic()+180
 while True:
  r['automatic_restart_membership']=state()
  m=r['automatic_restart_membership']
  if m and m['committed_voters']==[2] and m['learners']==[3] and m['last_applied']==m['journal_commit_index']==m['last_log_index']:break
  save();assert time.monotonic()<deadline,'learner automatic recovery did not converge';time.sleep(3)
 # First observation after startup is automatic recovery, before any admission
 # retry; the retry cannot manufacture a successful boot test.
 assert not m['local_voter'] and m['role']=='follower'
 r['after_restart']=admit();assert r['after_restart']['already_admitted']
 assert hashlib.sha256((root/f'node3/pg_raft_learner_baseline.{gid}').read_bytes()).hexdigest()==r['receipt_hash']
 assert query('SELECT partdist.pg_raft_local_incarnation_status(%s)',(gid,))[0][0]==r['identity']
 r['after']=other_data();assert r['after']==r['before']
 r['fences']=query("SELECT conname FROM pg_constraint WHERE conrelid=%s AND conname IN ('shardpg_onboarding_write_fence','shardpg_learner_write_fence') ORDER BY conname",(r['first']['local_oid'],));assert len(r['fences'])==2
 r['vacu_prepared']=query("SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0];assert r['vacu_prepared']==('on',0)
 r['passed']=True;save();print(json.dumps({'passed':True,'first':r['first'],'membership':m,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in (1,2,3):(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-120000:])
 raise
