#!/usr/bin/env python3
"""Real persisted control ACK vs diagnostic-table locks in the named disposable fixture."""
import hashlib,json,pathlib,socket,subprocess,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'projection-independent-r23';out.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,49:18749,51:18751,57:18757}
report={'scope':'control NOOP, actual SQL locks and restart; not physical data-group/power-loss proof','cases':[],'steps':[]}
stopped=set();locker=None

def save():(out/'result.json').write_text(json.dumps(report,indent=2,default=str))
def conn(n):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=5);c.autocommit=True;return c
def query(c,s,args=()):
 with c.cursor() as q:q.execute(s,args);return q.fetchall() if q.description else []
def sql(n,s,args=()):
 c=conn(n)
 try:query(c,'SET statement_timeout=30000');return query(c,s,args)
 finally:c.close()
def state(n):return sql(n,'SELECT state,current_term,last_log_index,commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
def states():return {n:state(n) for n in ports if n not in stopped}
def ctl(n,action):
 args=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','45']
 args+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start']
 p=subprocess.run(args,text=True,capture_output=True,timeout=50)
 label=f'{len(report["steps"]):02}-{action}-{n}'
 (out/(label+'.log')).write_text(p.stdout+p.stderr);report['steps'].append({'step':label,'code':p.returncode});save();assert p.returncode==0
 if action=='stop':stopped.add(n)
 else:stopped.discard(n)
def stable():
 end=time.monotonic()+90;prior=None;since=time.monotonic()
 while True:
  s={n:state(n) for n in (1,2,3) if n not in stopped};w=[n for n,v in s.items() if v[0]=='leader'];key=(tuple((n,v[0],v[1]) for n,v in s.items()))
  if len(w)==1 and all(v[0] in ('leader','follower') for v in s.values()):
   if key==prior and time.monotonic()-since>=2:return w[0]
  if key!=prior:since=time.monotonic();prior=key
  if time.monotonic()>end:raise RuntimeError(('leader did not stabilize',s))
  time.sleep(.3)
def caught(index,nodes,timeout=90):
 end=time.monotonic()+timeout
 while True:
  s={n:state(n) for n in nodes};report['latest_states']=s;save()
  if all(v[3]>=index and v[4]>=index for v in s.values()):return s
  if time.monotonic()>end:raise RuntimeError(('prefix not converged',index,s))
  time.sleep(.4)
def prefix(n,index,label):
 p=subprocess.run(['/work/inspect-control-prefix',str(root/f'node{n}'),str(index)],text=True,capture_output=True,timeout=30)
 (out/(label+'.txt')).write_text(p.stdout+p.stderr);assert p.returncode==0
 rows=p.stdout.splitlines()[1:];assert len(rows)==index
 return rows
try:
 for mode in ('nonvoter','only-online-follower'):
  leader=stable();caught(state(leader)[3],list(ports))
  target=49 if mode=='nonvoter' else next(n for n in (1,2,3) if n!=leader)
  offline=None
  if mode=='only-online-follower':
   offline=next(n for n in (1,2,3) if n not in (leader,target));ctl(offline,'stop');assert stable()==leader
  case={'mode':mode,'probe':str(uuid.uuid4()),'leader':leader,'target':target,'offline':offline,'before':states()};report['cases'].append(case);save()
  locker=conn(target);locker.autocommit=False
  query(locker,'SET LOCAL lock_timeout=10000');query(locker,'LOCK TABLE partdist.raft_log IN ACCESS EXCLUSIVE MODE')
  case['lock_acquired']=True;save();start=time.monotonic()
  try:
   index=sql(leader,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP',%s)",(json.dumps({'probe':case['probe']}),))[0][0]
   case['returned_index']=index
  except psycopg2.Error as e:
   case['sqlstate']=e.pgcode;index=0
  case['elapsed_seconds']=time.monotonic()-start;case['outcome']='confirmed' if index>0 else 'unknown';save()
  if index<=0:raise RuntimeError('proposal outcome unknown; retain probe and inspect without re-appending')
  case['while_locked']=caught(index,[leader,target]);save()
  assert case['while_locked'][leader][0]=='leader' and case['while_locked'][leader][1]==case['before'][leader][1]
  locker.rollback();locker.close();locker=None
  end=time.monotonic()+90
  while True:
   row=sql(target,"SELECT term,op_type,committed,payload::jsonb->>'probe' FROM partdist.raft_log WHERE group_id=0 AND log_index=%s",(index,))
   if row and row[0][1:]==('OP_NOOP',True,case['probe']):break
   if time.monotonic()>end:raise RuntimeError(('projection not repaired',row))
   time.sleep(.4)
  case['repaired_projection']=row;save()
  ctl(target,'stop');case['target_prefix_sha256']=hashlib.sha256(('\n'.join(prefix(target,index,mode+'-target-prefix'))+'\n').encode()).hexdigest();ctl(target,'start')
  case['after_restart']=caught(index,[target]);case['passed']=True;save()
  if offline is not None:ctl(offline,'start')
 report['final_leader']=stable();report['final']=caught(max(c['returned_index'] for c in report['cases']),list(ports));report['passed']=True;save();print(json.dumps(report))
except BaseException as e:report['error']=repr(e);save();raise
finally:
 if locker is not None:locker.rollback();locker.close()
 for n in sorted(stopped):ctl(n,'start')
