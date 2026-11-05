"""Real public control learner/JOINT/FINAL operations on the disposable cluster.

No direct peer/SQL metadata edits. This is control membership, not acceptance of
the full node expansion/business migration/cleanup/removal product workflow.
"""
import concurrent.futures
import json
import pathlib
import socket
import subprocess
import time
import uuid
import psycopg2

root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'control-membership-r36';out.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,49:18749,51:18751,57:18757}
r={'scope':'real public control membership only; no business data migration or node retirement',
   'requests':{name:str(uuid.uuid4()) for name in ('learner','promote','remove','conflict')},'calls':[],'stages':{}}
stopped=set()
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=()):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=15);c.autocommit=True
 try:
  with c.cursor() as q:q.execute('SET statement_timeout=20000');q.execute(s,args);return q.fetchall()
 finally:c.close()
def state(n):return sql(n,'SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
def leader():
 deadline=time.monotonic()+90
 while True:
  states={n:state(n) for n in ports if n not in stopped};ls=[n for n,v in states.items() if v[0]=='leader']
  if len(ls)==1:return ls[0]
  assert time.monotonic()<deadline,states;time.sleep(.5)
def call(n,fn,request,target=49):
 s='SELECT partdist.'+fn+'(%s::uuid)' if fn=='pg_raft_control_finalize' else 'SELECT partdist.'+fn+'(%s,%s::uuid)'
 args=(request,) if fn=='pg_raft_control_finalize' else (target,request)
 item={'node':n,'sql':s,'args':args,'at':time.time()}
 try:
  value=sql(n,s,args)[0][0];item['result']=value;return value
 except psycopg2.Error as e:
  item.update({'sqlstate':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint});raise
 finally:r['calls'].append(item);save()
def request(fn,key,target=49):
 deadline=time.monotonic()+180
 while True:
  n=leader()
  try:
   v=call(n,fn,r['requests'][key],target)
   if v and v>0:return v
  except psycopg2.Error as e:
   # Only readiness/timeout outcomes retry the exact UUID. Integrity errors stop.
   if e.pgcode not in ('55000','55P03','57014'):raise
  assert time.monotonic()<deadline,(fn,r['calls'][-1]);time.sleep(.5)
def converged(label,index,old,new,learners):
 deadline=time.monotonic()+120
 while True:
  m={n:sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in ports if n not in stopped}
  if all(v and v['config_index']==index and v['committed_voters']==old and
         v['committed_new_voters']==new and v['learners']==learners and
         v['journal_commit_index']>=index and v['last_applied']>=index and
         v['configuration_snapshot_index']>=index for v in m.values()):
   r['stages'][label]=m;save();return m
  assert time.monotonic()<deadline,m;time.sleep(.5)
def ctl(n,action):
 p=subprocess.run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','45']+
                  (['-m','fast','stop'] if action=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start']),capture_output=True,text=True,timeout=60)
 label=f'{len(r.get("restarts",[])):02}-{action}-{n}'
 (out/(label+'.log')).write_text(p.stdout+p.stderr);r.setdefault('restarts',[]).append({'stage':label,'code':p.returncode});save();assert p.returncode==0
 if action=='stop':stopped.add(n)
 else:stopped.discard(n)
try:
 save();r['before']={n:sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in ports}
 assert all(v['committed_voters']==[1,2,3] and not v['learners'] and v['membership_change_supported'] for v in r['before'].values())
 assert not r['before'][49]['local_voter']
 a=request('pg_raft_control_add_learner','learner');r['learner_index']=a
 m=converged('learner',a,[1,2,3],[],[49]);assert not m[49]['local_voter']
 assert call(49,'pg_raft_control_add_learner',r['requests']['learner'])==a
 try:call(leader(),'pg_raft_control_add_learner',r['requests']['learner'],51)
 except psycopg2.Error as e:assert e.pgcode=='23505';r['uuid_conflict_rejected']=True
 else:raise AssertionError('reused request UUID with different target was accepted')
 # Two genuine clients ask for the same transition; the durable request is one.
 n=leader()
 def concurrent_request(_):
  try:return {'value':call(n,'pg_raft_control_promote_learner',r['requests']['promote'])}
  except psycopg2.Error as e:return {'sqlstate':e.pgcode}
 with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
  r['parallel_promote']=list(pool.map(concurrent_request,range(2)))
 b=request('pg_raft_control_promote_learner','promote');r['joint_index']=b
 assert all(v.get('value',b) in (0,b) for v in r['parallel_promote'])
 converged('joint',b,[1,2,3],[1,2,3,49],[])
 try:call(leader(),'pg_raft_control_add_learner',r['requests']['conflict'],51)
 except psycopg2.Error as e:assert e.pgcode=='55000';r['interleaved_change_rejected']=True
 else:raise AssertionError('interleaved change while joint was accepted')
 final=request('pg_raft_control_finalize','promote');r['final_index']=final
 m=converged('final',final,[1,2,3,49],[],[]);assert m[49]['local_voter']
 ctl(49,'stop');ctl(49,'start')
 m=converged('voter_restart',final,[1,2,3,49],[],[]);assert m[49]['local_voter']
 assert call(49,'pg_raft_control_finalize',r['requests']['promote'])==final
 remove=request('pg_raft_control_remove_voter','remove');r['remove_joint_index']=remove
 converged('remove_joint',remove,[1,2,3,49],[1,2,3],[])
 end=request('pg_raft_control_finalize','remove');r['remove_final_index']=end
 m=converged('remove_final',end,[1,2,3],[],[]);assert not m[49]['local_voter']
 assert call(49,'pg_raft_control_finalize',r['requests']['remove'])==end
 ctl(49,'stop');ctl(49,'start')
 m=converged('removed_restart',end,[1,2,3],[],[]);assert not m[49]['local_voter']
 assert sql(2,'SELECT partdist.pg_raft_group_membership_change_supported(102010)')[0][0] is False
 r['vacu_prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports}
 assert all(v==('on',0) for v in r['vacu_prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'indexes':[a,b,final,remove,end],'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  p=root/f'node{n}'/'server.log'
  if p.exists():(out/f'failure-node{n}-tail.log').write_bytes(p.read_bytes()[-60000:])
 raise
finally:
 for n in list(stopped):ctl(n,'start')
