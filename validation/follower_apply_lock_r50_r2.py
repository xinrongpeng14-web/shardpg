"""Real durable follower ACK while its node-map application is blocked and another voter is offline; no business DML."""
import json,pathlib,socket,subprocess,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-projection-trim-r50/result.json').read_text())['passed']
out=root/'evidence'/'follower-apply-lock-r50-r2';out.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,49:18749,51:18751,57:18757};r={'scope':__doc__,'steps':[]};holder=None;txn=None;offline=None

def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def conn(n,auto=False):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=30000 -c lock_timeout=2000',application_name='r50-r2-follower-apply-lock');c.autocommit=auto;return c
def query(c,s,a=()):
 with c.cursor() as q:q.execute(s,a) if a else q.execute(s);return q.fetchall() if q.description else []
def sql(n,s,a=(),auto=False):
 c=conn(n,auto)
 try:return query(c,s,a)
 finally:c.close()
def state(n):
 m=sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0];assert m;return [m[k] for k in ('role','current_term','leader_node','journal_commit_index','last_applied','last_log_index')]
def ctl(n,a):
 p=subprocess.run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60']+(['-m','fast','stop'] if a=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start']),capture_output=True,text=True,timeout=70)
 (out/(a+'-'+str(n)+'.log')).write_text(p.stdout+p.stderr);r['steps'].append({'node':n,'action':a,'code':p.returncode});save();assert p.returncode==0
try:
 r['before']={n:state(n) for n in ports};leaders=[n for n,s in r['before'].items() if s[0]=='leader'];assert len(leaders)==1;leader=leaders[0];assert leader in (1,2,3)
 r['prepared_before']=sql(2,'SELECT gid,transaction FROM pg_prepared_xacts');assert r['prepared_before']==[]
 keep,offline=[n for n in (1,2,3) if n!=leader];r.update(leader=leader,keep=keep,offline=offline);ctl(offline,'stop')
 holder=conn(keep);query(holder,'LOCK TABLE partdist.node_map IN SHARE MODE');r['lock_pid']=holder.get_backend_pid();save()
 txn=conn(leader);start=time.monotonic();payload={'node_id':leader,'status':'active','probe':'r50-follower-apply-'+str(uuid.uuid4())}
 index=query(txn,"SELECT partdist.pg_raft_group_propose(0,'OP_NODE_STATUS',%s)",(json.dumps(payload),))[0][0];r.update(index=index,propose_seconds=time.monotonic()-start);save();assert index>0
 r['leader_with_lock']=state(leader);r['follower_with_lock']=state(keep)
 assert r['leader_with_lock'][3]>=index
 deadline=time.monotonic()+60
 while True:
  r['follower_with_lock']=state(keep);save()
  if r['follower_with_lock'][3]>=index:break
  assert time.monotonic()<deadline;time.sleep(1)
 assert r['follower_with_lock'][4]<index
 r['blocked_apply']=sql(keep,"SELECT pid,wait_event_type,wait_event,pg_blocking_pids(pid),left(query,160) FROM pg_stat_activity WHERE state='active' AND query LIKE 'SELECT partdist.pg_raft_apply_committed%'");save()
 # No inline INSERT: the caller may roll back without undoing consensus.
 txn.rollback();txn.close();txn=None
 r['after_caller_rollback']=state(leader);assert r['after_caller_rollback'][3]>=index
 holder.rollback();holder.close();holder=None
 ctl(offline,'start');offline=None
 end=time.monotonic()+180
 while True:
  states={n:state(n) for n in ports};r['states']=states
  mirror=sql(leader,'SELECT term,op_type,payload,committed FROM partdist.raft_log WHERE group_id=0 AND log_index=%s',(index,));r['mirror']=mirror;save()
  if all(s[3]>=index and s[4]>=index and s[0] in ('leader','follower') for s in states.values()) and len(mirror)==1 and mirror[0][1]=='OP_NODE_STATUS' and mirror[0][2]==payload and mirror[0][3]:break
  assert time.monotonic()<end;time.sleep(2)
 r['prepared_after']=sql(2,'SELECT gid,transaction FROM pg_prepared_xacts');assert r['prepared_after']==r['prepared_before']
 r['passed']=True;save();print(json.dumps({'passed':True,'index':index,'propose_seconds':r['propose_seconds'],'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}'/'server.log').read_bytes()[-80000:])
 raise
finally:
 if txn is not None:txn.close()
 if holder is not None:holder.close()
 if offline is not None:ctl(offline,'start')
