"""Real data learner -> JOINT -> FINAL, configuration restart, source removal and old-voter return. Empty onboarding shard; no business migration or cleanup claim."""
import concurrent.futures,hashlib,json,pathlib,socket,subprocess,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin';gid=102012
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-data-membership-r66/result.json').read_text())['passed']
assert json.loads((root/'evidence/parwal-dedup-r66-r2/result.json').read_text())['passed']
out=root/'evidence/data-membership-r66';out.mkdir(exist_ok=False)
r={'scope':__doc__,'requests':{k:str(uuid.uuid4()) for k in ('promote','remove','conflict')},'calls':[],'stages':{}};stopped=set()
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,query,args=(),auto=True):
 c=psycopg2.connect(host='127.0.0.1',port=18731+n,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r66-data-membership-verifier');c.autocommit=auto
 try:
  with c.cursor() as q:q.execute(query,args);return q.fetchall() if q.description else None
 finally:c.close()
def state(n):return sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0]
def leader():
 end=time.monotonic()+100
 while True:
  m={n:state(n) for n in (2,3) if n not in stopped};leaders=[n for n,v in m.items() if v and v['role']=='leader']
  if len(leaders)==1:return leaders[0]
  assert time.monotonic()<end,m;time.sleep(2)
def call(n,fn,key,target=3):
 q='SELECT partdist.'+fn+'(%s,%s::uuid)' if fn=='pg_raft_group_finalize' else 'SELECT partdist.'+fn+'(%s,%s,%s::uuid)'
 args=(gid,r['requests'][key]) if fn=='pg_raft_group_finalize' else (gid,target,r['requests'][key]);item={'node':n,'sql':q,'args':args};start=time.monotonic()
 try:v=sql(n,q,args)[0][0];item['result']=v;return v
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:item['seconds']=time.monotonic()-start;r['calls'].append(item);save()
def request(fn,key,target=3):
 end=time.monotonic()+240
 while True:
  try:
   v=call(leader(),fn,key,target)
   if v and v>0:return v
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014','08006'):raise
  assert time.monotonic()<end,r['calls'][-1];time.sleep(3)
def converge(label,index,old,new,learners):
 end=time.monotonic()+180
 while True:
  m={n:state(n) for n in (2,3) if n not in stopped};r['stages'][label]=m;save()
  if all(v and v['config_index']==index and v['committed_voters']==old and v['committed_new_voters']==new and v['learners']==learners and v['journal_commit_index']>=index and v['last_applied']>=index and v['configuration_snapshot_index']>=index for v in m.values()):return m
  assert time.monotonic()<end,m;time.sleep(3)
def ctl(n,action):
 p=subprocess.run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60']+(['-m','fast','stop'] if action=='stop' else ['-l',str(root/f'node{n}/server.log'),'start']),capture_output=True,text=True,timeout=75)
 label=f'{len(r.get("restarts",[])):02}-{action}-{n}';(out/(label+'.log')).write_text(p.stdout+p.stderr);r.setdefault('restarts',[]).append({'label':label,'code':p.returncode});save();assert p.returncode==0
 if action=='stop':stopped.add(n)
 else:stopped.discard(n)
try:
 save();r['before']={n:state(n) for n in (2,3)}
 assert all(m['committed_voters']==[2] and m['learners']==[3] and m['config_index']==11 for m in r['before'].values())
 r['receipt_hash']=hashlib.sha256((root/f'node3/pg_raft_learner_baseline.{gid}').read_bytes()).hexdigest()
 joint=request('pg_raft_group_promote_learner','promote');r['joint']=joint
 converge('promote_joint',joint,[2],[2,3],[])
 try:call(leader(),'pg_raft_group_add_learner','conflict',49);raise AssertionError('interleaving accepted')
 except psycopg2.Error as e:assert e.pgcode=='55000';r['interleaving_rejected']=True
 ctl(3,'stop');ctl(3,'start')
 converge('joint_checkpoint_restart',joint,[2],[2,3],[])
 final=request('pg_raft_group_finalize','promote');r['final']=final
 m=converge('promote_final',final,[2,3],[],[]);assert all(v['local_voter'] for v in m.values())
 assert call(3,'pg_raft_group_finalize','promote')==final
 assert call(3,'pg_raft_group_promote_learner','promote')==joint
 ctl(3,'stop');ctl(3,'start');converge('stable_checkpoint_restart',final,[2,3],[],[])
 remove=request('pg_raft_group_remove_voter','remove',2);r['remove_joint']=remove
 converge('remove_joint',remove,[2,3],[3],[])
 end=request('pg_raft_group_finalize','remove');r['remove_final']=end
 # A removed source can lag the notification until reconnect. Its historical
 # final retry is tested once ordinary replication has delivered the boundary.
 converge('remove_final',end,[3],[],[])
 deadline=time.monotonic()+120
 while True:
  m=state(3)
  if m and m['role']=='leader' and m['local_voter']:break
  assert time.monotonic()<deadline,m;time.sleep(2)
 assert call(3,'pg_raft_group_finalize','remove')==end
 ctl(2,'stop');ctl(2,'start');m=converge('removed_source_restart',end,[3],[],[])
 assert not m[2]['local_voter'] and m[2]['role']=='follower'
 deadline=time.monotonic()+180
 while True:
  m=state(3)
  r['new_primary_route']=sql(3,'SELECT primary_node,primary_term FROM partdist.partition_map WHERE partition_id=%s',(gid,));save()
  if m and m['role']=='leader' and m['last_log_index']==m['last_applied']==m['journal_commit_index'] and r['new_primary_route'] and r['new_primary_route'][0][0]==3:break
  assert time.monotonic()<deadline,'new primary route/physical handover did not converge';time.sleep(3)
 ctl(3,'stop');ctl(3,'start')
 converge('new_primary_restart',end,[3],[],[])
 assert hashlib.sha256((root/f'node3/pg_raft_learner_baseline.{gid}').read_bytes()).hexdigest()==r['receipt_hash']
 r['requests_status']={n:{k:sql(n,'SELECT partdist.pg_raft_group_membership_request_status(%s,%s::uuid)',(gid,r['requests'][k]))[0][0] for k in ('promote','remove')} for n in (2,3)}
 assert all(v['state']=='final_committed' for x in r['requests_status'].values() for v in x.values())
 r['source_still_retained']=sql(2,'SELECT local_oid FROM partdist.shard_identity WHERE global_shard_id=%s',(gid,));assert r['source_still_retained']
 r['vacu_prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in (1,2,3)};assert all(x==('on',0) for x in r['vacu_prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'indexes':[joint,final,remove,end],'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in (1,2,3):(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-150000:])
 raise
finally:
 for n in list(stopped):ctl(n,'start')
