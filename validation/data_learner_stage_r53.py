"""Real target-side prefix staging, restart and retry on a node hosting other groups. No physical migration claim."""
import hashlib,json,pathlib,socket,subprocess,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-learner-stage-r53/result.json').read_text())['passed']
prior=json.loads((root/'evidence/data-learner-invitation-r50/result.json').read_text());assert prior['passed']
out=root/'evidence/data-learner-stage-r53';out.mkdir(exist_ok=False);gid=102012;request=prior['request'];r={'scope':__doc__,'request':request,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,q,a=(),auto=True):
 c=psycopg2.connect(host='127.0.0.1',port={1:18732,2:18733,3:18734}[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=30000 -c lock_timeout=1000',application_name='r53-learner-stage');c.autocommit=auto;item={'node':n,'sql':q,'args':a};t=time.monotonic()
 try:
  with c.cursor() as cur:
   cur.execute(q,a) if a else cur.execute(q);v=cur.fetchall() if cur.description else None
  item['result']=v;return v
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:c.close();item['seconds']=time.monotonic()-t;r['calls'].append(item);save()
def others():
 return {str(g):sql(3,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for g in (102011,102013)}
def call():return sql(3,'SELECT partdist.pg_raft_group_stage_learner(%s,%s,%s::uuid)',(gid,2,request))[0][0]
try:
 r['before']=others();assert all(x and x['committed_voters']==[3] for x in r['before'].values())
 assert sql(3,'SELECT partdist.pg_raft_local_incarnation_status(%s)',(gid,))[0][0]['status']=='never_seen'
 q='SELECT partdist.pg_raft_group_stage_learner(%s,%s,%s::uuid)'
 for source,req,auto in [(2,request,False),(2,str(uuid.uuid4()),True),(1,request,True)]:
  try:sql(3,q,(gid,source,req),auto);raise AssertionError('invalid request accepted')
  except psycopg2.Error as e:assert e.pgcode==('25001' if not auto else '55000'),e.pgcode
  assert sql(3,'SELECT partdist.pg_raft_local_incarnation_status(%s)',(gid,))[0][0]['status']=='never_seen'
 r['first']=call();assert r['first']['state']=='prefix_staged_nonvoting' and not r['first']['already_staged']
 assert r['first']['invitation_index']==prior['index']
 r['repeat']=call();assert r['repeat']['already_staged'] and r['repeat']['stored_commit']==r['first']['stored_commit']
 receipt=root/f'node3/pg_raft_learner_stage.{gid}';r['receipt_sha256']=hashlib.sha256(receipt.read_bytes()).hexdigest()
 r['rli']=sql(3,'SELECT partdist.pg_raft_local_incarnation_status(%s)',(gid,))[0][0];assert r['rli']['state']=='staging' and r['rli']['authorization_group_id']==gid
 assert sql(3,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0] is None
 for name in ('pg_raft_seen','pg_raft_hardstate','pg_raft_durable_log','pg_raft_initial_baseline'):assert not (root/f'node3/{name}.{gid}').exists()
 assert sql(3,'SELECT count(*) FROM partdist.shard_identity WHERE global_shard_id=%s',(gid,))[0][0]==0
 assert sql(3,'SELECT count(*) FROM pg_prepared_xacts')[0][0]==0
 for action in ('stop','start'):
  args=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/'node3'),'-w','-t','60']+(['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node3/server.log'),'start'])
  p=subprocess.run(args,capture_output=True,text=True,timeout=70);(out/(action+'.log')).write_text(p.stdout+p.stderr);assert p.returncode==0
 deadline=time.monotonic()+180
 while True:
  try:
   r['after_restart']=call();r['after']=others()
   if all(x and x['role']=='leader' and x['committed_voters']==[3] for x in r['after'].values()):break
  except psycopg2.Error as e:r['retry_error']={'code':e.pgcode,'message':e.diag.message_primary}
  save();assert time.monotonic()<deadline,'restart/retry did not converge';time.sleep(3)
 assert r['after_restart']['already_staged'] and r['after_restart']['stored_commit']==r['first']['stored_commit']
 assert hashlib.sha256(receipt.read_bytes()).hexdigest()==r['receipt_sha256']
 assert sql(3,'SELECT partdist.pg_raft_local_incarnation_status(%s)',(gid,))[0][0]==r['rli']
 assert sql(3,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0] is None
 r['vacu']=sql(3,"SELECT current_setting('shardpg.first_shard_coordinator')")[0][0];assert r['vacu']=='on'
 r['passed']=True;save();print(json.dumps({'passed':True,'first':r['first'],'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in (1,2,3):(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-100000:])
 raise
