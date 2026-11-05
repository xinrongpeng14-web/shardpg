"""Finish the previously timed-out automatic learner recovery, then real data JOINT/FINAL with restart and immutable baseline verification. This does not authorize source cleanup."""
import json,pathlib,socket,subprocess,time,uuid,hashlib
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-local-capture-r75/result.json').read_text())['passed']
prior=json.loads((root/'evidence/learner49-admission-r74/result.json').read_text());assert prior['first']['state']=='learner_admitted' and 'did not converge' in prior['error']
invitation=json.loads((root/'evidence/learner49-import-r74/result.json').read_text())['request']
out=root/'evidence/learner49-membership-r75';out.mkdir(exist_ok=False);gid=102012;ports={1:18732,2:18733,3:18734,49:18749};stopped=set()
r={'scope':__doc__,'invitation':invitation,'promote_request':str(uuid.uuid4()),'calls':[],'stages':{}}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def query(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=120000 -c lock_timeout=2000',application_name='r75-data-membership');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
def state(n):return query(n,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0]
def transition(final=False):
 deadline=time.monotonic()+300
 while True:
  try:
   m={n:state(n) for n in (3,49)};leaders=[n for n,v in m.items() if v and v['role']=='leader']
   if len(leaders)==1:
    sql='SELECT partdist.pg_raft_group_finalize(%s,%s::uuid)' if final else 'SELECT partdist.pg_raft_group_promote_learner(%s,%s,%s::uuid)'
    args=(gid,r['promote_request']) if final else (gid,49,r['promote_request']);v=query(leaders[0],sql,args)[0][0]
    if v and v>0:return v
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014','08006'):raise
  assert time.monotonic()<deadline,'member transition did not commit';time.sleep(3)
def converge(label,index,old,new,learners):
 deadline=time.monotonic()+240
 while True:
  m={n:state(n) for n in (2,3,49)};r['stages'][label]=m;save()
  if all(v and v['config_index']==index and v['committed_voters']==old and v['committed_new_voters']==new and v['learners']==learners and v['journal_commit_index']>=index and v['last_applied']>=index and v['configuration_snapshot_index']>=index for v in m.values()):return m
  assert time.monotonic()<deadline,'configuration not converged: '+label;time.sleep(3)
def ctl(action):
 p=subprocess.run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),'/work/pg-install/bin/pg_ctl','-D',str(root/'node49'),'-w','-t','60']+(['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node49/server.log'),'start']),capture_output=True,text=True,timeout=75)
 (out/(action+'.log')).write_text(p.stdout+p.stderr);assert p.returncode==0
 if action=='stop':stopped.add(49)
 else:stopped.discard(49)
try:
 r['automatic_recovery']=state(49);m=r['automatic_recovery'];assert m['last_applied']==m['journal_commit_index']==m['last_log_index'] and not m['local_voter'] and m['learners']==[49]
 r['admission_repeat']=query(49,'SELECT partdist.pg_raft_group_admit_learner(%s,%s,%s::uuid)',(gid,3,invitation))[0][0];assert r['admission_repeat']['already_admitted'] and not r['admission_repeat']['source_cleanup_allowed']
 path=root/f'node49/pg_raft_learner_baseline.{gid}';r['baseline_hash']=hashlib.sha256(path.read_bytes()).hexdigest();assert r['baseline_hash']==prior['receipt_hash']
 r['joint']=transition();save();converge('joint',r['joint'],[3],[3,49],[])
 r['final']=transition(True);save();m=converge('final',r['final'],[3,49],[],[]);assert m[3]['local_voter'] and m[49]['local_voter'] and not m[2]['local_voter']
 assert query(49,'SELECT partdist.pg_raft_group_finalize(%s,%s::uuid)',(gid,r['promote_request']))[0][0]==r['final']
 assert query(49,'SELECT partdist.pg_raft_group_promote_learner(%s,49,%s::uuid)',(gid,r['promote_request']))[0][0]==r['joint']
 assert query(49,'SELECT count(*) FROM pg_prepared_xacts')[0][0]==0
 ctl('stop');ctl('start');m=converge('voter_restart',r['final'],[3,49],[],[])
 assert hashlib.sha256(path.read_bytes()).hexdigest()==r['baseline_hash']
 r['request_status']={n:query(n,'SELECT partdist.pg_raft_group_membership_request_status(%s,%s::uuid)',(gid,r['promote_request']))[0][0] for n in (2,3,49)};assert all(v['state']=='final_committed' for v in r['request_status'].values())
 r['vacu_prepared']={n:query(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports};assert all(v==('on',0) for v in r['vacu_prepared'].values())
 r['route_observed']={n:query(n,'SELECT primary_node,secondary_nodes,primary_term FROM partdist.partition_map WHERE partition_id=%s',(gid,)) for n in ports}
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out),'joint':r['joint'],'final':r['final']}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-150000:])
 raise
finally:
 if stopped:ctl('start')
