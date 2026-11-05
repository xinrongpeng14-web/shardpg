"""Real control self-removal and a lagging old member facing a new leader.

Only public membership requests. A temporary singleton configuration is part
of this isolated protocol test, not a recommended deployment topology.
--resume retains every original request UUID and continues the recorded phase.
"""
import json
import pathlib
import socket
import subprocess
import sys
import time
import uuid
import psycopg2

root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'control-membership-fault-r36'
ports={1:18732,2:18733,3:18734,49:18749,51:18751,57:18757}
resume='--resume' in sys.argv
if resume:
 r=json.loads((out/'result.json').read_text());r.setdefault('prior_failures',[]).append(r.pop('error',None))
else:
 out.mkdir(exist_ok=False)
 r={'scope':'public control member changes with node3 stopped; leader self-removal and new-voter election; no business migration',
    'cursor':0,'requests':{},'calls':[],'phases':[],'restarts':[]}
stopped=set()
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=()):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=15);c.autocommit=True
 try:
  with c.cursor() as q:q.execute('SET statement_timeout=20000');q.execute(s,args);return q.fetchall()
 finally:c.close()
state_sql='SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0'
def leader():
 deadline=time.monotonic()+120
 while True:
  states={n:sql(n,state_sql)[0] for n in ports if n not in stopped};ls=[n for n,v in states.items() if v[0]=='leader']
  if len(ls)==1:return ls[0]
  assert time.monotonic()<deadline,states;time.sleep(.5)
def ctl(n,action):
 p=subprocess.run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','45']+
                  (['-m','fast','stop'] if action=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start']),capture_output=True,text=True,timeout=60)
 label=f'{len(r["restarts"]):02}-{action}-{n}'
 (out/(label+'.log')).write_text(p.stdout+p.stderr);r['restarts'].append({'stage':label,'code':p.returncode});save();assert p.returncode==0
 if action=='stop':stopped.add(n)
 else:stopped.discard(n)
def change(label,fn,key,target,old,new,learners):
 request=r['requests'].setdefault(key,str(uuid.uuid4()));save()
 statement='SELECT partdist.'+fn+'(%s::uuid)' if fn=='pg_raft_control_finalize' else 'SELECT partdist.'+fn+'(%s,%s::uuid)'
 args=(request,) if fn=='pg_raft_control_finalize' else (target,request)
 deadline=time.monotonic()+240
 while True:
  node=leader();item={'phase':label,'node':node,'sql':statement,'args':args,'at':time.time()}
  try:
   value=sql(node,statement,args)[0][0];item['result']=value
  except psycopg2.Error as e:
   value=0;item.update({'sqlstate':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint})
   if e.pgcode not in ('55000','55P03','57014',None):raise
  finally:r['calls'].append(item);save()
  if value and value>0:break
  assert time.monotonic()<deadline,item;time.sleep(.5)
 deadline=time.monotonic()+180
 while True:
  configs={n:sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in ports if n not in stopped}
  if all(v and v['config_index']==value and v['committed_voters']==old and
         v['committed_new_voters']==new and v['learners']==learners and
         v['journal_commit_index']>=value and v['last_applied']>=value and
         v['configuration_snapshot_index']>=value for v in configs.values()):break
  assert time.monotonic()<deadline,(label,value,configs);time.sleep(.5)
 r['phases'].append({'label':label,'index':value,'requested_at_node':node,'configs':configs});save()

actions=[];voters=[1,2,3]
def join(node):
 global voters
 old=voters[:];new=sorted(old+[node]);key='join-'+str(node)
 actions.extend([(key+'-learner','pg_raft_control_add_learner',key+'-learner',node,old,[],[node]),
                 (key+'-joint','pg_raft_control_promote_learner',key, node,old,new,[]),
                 (key+'-final','pg_raft_control_finalize',key,0,new,[],[])])
 voters=new
def remove(node):
 global voters
 old=voters[:];new=[n for n in old if n!=node];key='remove-'+str(node)
 actions.extend([(key+'-joint','pg_raft_control_remove_voter',key,node,old,new,[]),
                 (key+'-final','pg_raft_control_finalize',key,0,new,[],[])])
 voters=new
join(49);remove(3);remove(1);remove(2)
restore_at=len(actions)
join(1);join(2);join(3);remove(49)
def old_member_recovery():
 if 3 in stopped:ctl(3,'start')
 deadline=time.monotonic()+180
 while True:
  configs={n:sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in ports}
  n=leader()
  if n==49 and all(v and v['committed_voters']==[49] and not v['committed_new_voters'] and
                  not v['learners'] and v['last_applied']>=r['phases'][-1]['index'] for v in configs.values()):break
  assert time.monotonic()<deadline,(n,configs);time.sleep(.5)
 r['new_leader_old_member_recovery']={'leader':n,'configs':configs};save()
 # An old member with a valid node incarnation still cannot raise the term.
 ident=sql(3,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
 cert=(root/'node3'/'pg_raft_node_genesis').read_bytes()
 c=psycopg2.connect(host='127.0.0.1',port=ports[49],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=15);c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute('SET statement_timeout=15000')
   q.execute('SELECT partdist.pg_raft_peer_hello_v2(%s,%s,3,49,%s,%s,%s)',
             (psycopg2.Binary(uuid.UUID(ident['cluster_uuid']).bytes),[1,2,3],psycopg2.Binary(cert),ident['system_identifier'],psycopg2.Binary(uuid.UUID(ident['incarnation']).bytes)))
   assert q.fetchone()[0] is not None
   before=sql(49,state_sql)[0]
   q.execute('SELECT partdist.pg_raft_rpc(%s)',(f'RV {before[1]+100} 3 {before[4]} {before[1]} 0',));answer=q.fetchone()[0]
   after=sql(49,state_sql)[0]
   assert answer.endswith(' 0') and after[1]==before[1]
   r['old_voter_rejected']={'reply':answer,'before':before,'after':after};save()
 finally:c.close()
try:
 if not resume:
  r['before']={n:sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in ports}
  assert all(v['committed_voters']==[1,2,3] and not v['learners'] for v in r['before'].values());save()
 if r['cursor']<restore_at:
  if (root/'node3'/'postmaster.pid').exists():ctl(3,'stop')
  else:stopped.add(3)
 while r['cursor']<len(actions):
  if r['cursor']==restore_at and 'new_leader_old_member_recovery' not in r:old_member_recovery()
  change(*actions[r['cursor']]);r['cursor']+=1;save()
 r['after']={n:sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in ports}
 assert all(v['committed_voters']==[1,2,3] and not v['learners'] for v in r['after'].values())
 r['vacu_prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports}
 assert all(v==('on',0) for v in r['vacu_prepared'].values())
 r['genesis_addresses']={n:sql(n,"SELECT node_id,hostname,port,last_index FROM partdist.raft_node_identity_current WHERE node_id IN (1,2,3) ORDER BY node_id") for n in ports}
 for rows in r['genesis_addresses'].values():
  assert len(rows)==3 and all(row[1] and row[2]==ports[row[0]] and row[3]>0 for row in rows),rows
 r['address_events']=sql(leader(),"SELECT (payload->>'node_id')::int,count(*) FROM partdist.raft_node_identity_events WHERE payload->>'kind'='address' AND (payload->>'node_id')::int IN (1,2,3) GROUP BY 1 ORDER BY 1")
 assert r['address_events']==[(1,1),(2,1),(3,1)],r['address_events']
 r['historical_retries']={n:sql(n,'SELECT partdist.pg_raft_control_promote_learner(1,%s::uuid)',(r['requests']['join-1'],))[0][0] for n in ports}
 expected=next(v['index'] for v in r['phases'] if v['label']=='join-1-joint');assert set(r['historical_retries'].values())=={expected}
 r['passed']=True;save();print(json.dumps({'passed':True,'phases':len(r['phases']),'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-{len(r.get("prior_failures",[]))}-node{n}.log').write_bytes((root/f'node{n}'/'server.log').read_bytes()[-80000:])
 raise
finally:
 for n in list(stopped):ctl(n,'start')
