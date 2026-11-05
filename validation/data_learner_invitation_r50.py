"""Real nonvoting data invitation, exact retry and source restart; target baseline is still pending."""
import json,pathlib,socket,subprocess,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-projection-trim-r50/result.json').read_text())['passed']
out=root/'evidence/data-learner-invitation-r50';out.mkdir(exist_ok=False)
gid=102012;target=3;ports={1:18732,2:18733,3:18734}
r={'scope':__doc__,'request':str(uuid.uuid4()),'calls':[],'commands':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=(),autocommit=True):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=30000 -c lock_timeout=2000',application_name='r50-data-learner');c.autocommit=autocommit
 item={'node':n,'query':s,'args':args};start=time.monotonic()
 try:
  with c.cursor() as q:q.execute(s,args);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:c.close();item['seconds']=time.monotonic()-start;r['calls'].append(item);save()
def ctl(action):
 start=time.monotonic();p=subprocess.run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/'node2'),'-w','-t','60']+(['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node2/server.log'),'start']),capture_output=True,text=True,timeout=90)
 (out/(action+'.log')).write_text(p.stdout+p.stderr);r['commands'].append({'action':action,'code':p.returncode,'seconds':time.monotonic()-start});save();assert p.returncode==0
def ready(index):
 deadline=time.monotonic()+180
 while True:
  m=sql(2,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0]
  if m and m['role']=='leader' and m['committed_voters']==[2] and m['learners']==[target] and m['config_index']==index and m['last_applied']>=index and m['configuration_snapshot_index']>=index:return m
  assert time.monotonic()<deadline,m;time.sleep(2)
try:
 r['before']=sql(2,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0]
 assert r['before']['committed_voters']==[2] and not r['before']['learners']
 # Target already has other admitted physical shards; merely receiving this
 # invitation must not allocate, overwrite or grant this shard's authority.
 r['target_other_before']={g:sql(3,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for g in (102011,102013)}
 assert all(m and m['committed_voters']==[3] for m in r['target_other_before'].values())
 assert sql(3,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0] is None
 statement='SELECT partdist.pg_raft_group_add_learner(%s,%s,%s::uuid)'
 try:sql(2,statement,(gid,target,r['request']),autocommit=False);raise AssertionError('explicit transaction accepted')
 except psycopg2.Error as e:assert e.pgcode=='25001'
 deadline=time.monotonic()+180
 while True:
  try:index=sql(2,statement,(gid,target,r['request']))[0][0]
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','57014','55P03'):raise
   index=0
  if index>0:break
  assert time.monotonic()<deadline;time.sleep(2)
 r['index']=index;r['after_invite']=ready(index);save()
 assert sql(2,statement,(gid,target,r['request']))[0][0]==index
 try:sql(2,statement,(gid,51,r['request']));raise AssertionError('UUID target conflict accepted')
 except psycopg2.Error as e:assert e.pgcode=='23505'
 r['request_status']=sql(2,'SELECT partdist.pg_raft_group_membership_request_status(%s,%s::uuid)',(gid,r['request']))[0][0]
 assert r['request_status']['state']=='learner_committed' and r['request_status']['origin_index']==index
 ctl('stop');ctl('start');r['after_restart']=ready(index)
 assert sql(2,statement,(gid,target,r['request']))[0][0]==index
 assert sql(3,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0] is None
 assert not (root/'node3'/f'pg_raft_durable_log.{gid}').exists()
 r['target_other_after']={g:sql(3,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for g in (102011,102013)}
 for g,m in r['target_other_after'].items():
  old=r['target_other_before'][g]
  assert m and m['committed_voters']==[3] and m['generation']==old['generation'] and m['journal_commit_index']>=old['journal_commit_index']
 r['vacu_prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)",autocommit=False)[0] for n in ports}
 assert all(v==('on',0) for v in r['vacu_prepared'].values())
 assert not r['after_restart']['membership_change_supported']
 r['passed']=True;save();print(json.dumps({'passed':True,'request':r['request'],'index':index,'scope':__doc__,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-100000:])
 raise
