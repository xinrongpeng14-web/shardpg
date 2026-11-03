"""Real expected-term barrier: lost reply, transaction rejection, request-specific RDL fsync EIO.
Only disposable v8. Uses process restarts and simulated I/O, never power-loss claims.
"""
import hashlib,json,pathlib,select,socket,subprocess,time
import psycopg2
from psycopg2 import extensions
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'control-barrier-fault-r32';out.mkdir(exist_ok=False);out.chmod(0o777)
r={'scope':'real control barrier; no business writes, membership transitions, or power-loss validation','steps':[]};stopped=set();injected=set()
ports={1:18732,2:18733,3:18734,49:18749,51:18751,57:18757}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def conn(n,async_=False):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=15,async_=async_)
 if not async_:c.autocommit=True
 return c
def q(c,s,args=()):
 with c.cursor() as cur:cur.execute(s,args);return cur.fetchall() if cur.description else []
def sql(n,s,args=()):
 c=conn(n)
 try:q(c,'SET statement_timeout=15000');return q(c,s,args)
 finally:c.close()
def state(n):return sql(n,'SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
def run(cmd,label,timeout=60):
 p=subprocess.run(cmd,text=True,capture_output=True,timeout=timeout);(out/(label+'.log')).write_text(p.stdout+p.stderr);r['steps'].append({'step':label,'code':p.returncode});save();assert p.returncode==0,(label,p.stderr)
def ctl(n,action,preload=False):
 env=['PGPASSFILE='+str(root/'pgpass')]
 if preload:env+=['LD_PRELOAD='+str(out/'fault.so'),'SHARDPG_TEST_ISOLATED=1','SHARDPG_FAULT_TARGET='+str(root/f'node{n}'/'pg_raft_durable_log.0'),'SHARDPG_FAULT_MODE=fsync','SHARDPG_FAULT_PID_FILE='+str(out/f'node{n}.pid'),'SHARDPG_FAULT_TRIGGER='+str(out/f'node{n}.trigger'),'SHARDPG_FAULT_HIT='+str(out/f'node{n}.hit')]
 cmd=['runuser','-u','postgres','--','env']+env+[pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','45']+(['-m','fast','stop'] if action=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start'])
 run(cmd,f'{len(r["steps"]):02}-{action}-{n}')
 if action=='stop':stopped.add(n)
 else:
  stopped.discard(n)
  if preload:injected.add(n)
  else:injected.discard(n)
def ready():
 end=time.monotonic()+120
 while True:
  states={n:state(n) for n in (1,2,3)};ls=[n for n,s in states.items() if s[0]=='leader']
  if len(ls)==1:
   l=ls[0];s=states[l];i=sql(l,'SELECT partdist.pg_raft_control_term_barrier(%s)',(s[1],))[0][0]
   if i>0 and s[2]==s[3]==s[4] and all(v[1]==s[1] and v[2]>=i for v in states.values()):return l,state(l)
  assert time.monotonic()<end,states;time.sleep(.5)
c=None;a=None
try:
 l,before=ready();term=before[1];idx=before[2];r['before_reply_loss']={'leader':l,'state':before};save()
 # Argument dependency means PgSleep is entered only after a positive durable result.
 a=conn(l,True)
 while True:
  poll=a.poll()
  if poll==extensions.POLL_OK:break
  select.select([a] if poll==extensions.POLL_READ else [],[a] if poll==extensions.POLL_WRITE else [],[],10)
 pid=a.get_backend_pid();cur=a.cursor();cur.execute('SELECT CASE WHEN partdist.pg_raft_control_term_barrier(%s)>0 THEN pg_sleep(8) ELSE pg_sleep(0) END',(term,))
 end=time.monotonic()+30
 while True:
  observed=sql(l,'SELECT wait_event,state FROM pg_stat_activity WHERE pid=%s',(pid,))
  if observed and observed[0][0]=='PgSleep':break
  assert time.monotonic()<end,observed;time.sleep(.05)
 r['reply_loss']={'backend_pid':pid,'observed':observed,'client_result_received':False};save();a.close();a=None
 r['reply_loss']['retry_index']=sql(l,'SELECT partdist.pg_raft_control_term_barrier(%s)',(term,))[0][0]
 assert r['reply_loss']['retry_index']==idx and state(l)[4]==idx
 c=conn(l);q(c,'BEGIN')
 try:q(c,'SELECT partdist.pg_raft_control_term_barrier(%s)',(term,));raise AssertionError('explicit transaction accepted')
 except psycopg2.Error as e:r['explicit_transaction_sqlstate']=e.pgcode;assert e.pgcode=='25001'
 q(c,'ROLLBACK');c.close();c=None;assert state(l)[4]==idx;save()
 run(['cc','-shared','-fPIC','-Wall','-Wextra','-Werror','-o',str(out/'fault.so'),'/source/pg-raft-src/test/hardstate_fault_inject.c','-ldl'],'build-fault')
 # No triggers/PID selectors exist while processes start and recover.
 for n in (1,2,3):ctl(n,'stop')
 for n in (1,2,3):ctl(n,'start',True)
 l,before=ready();term=before[1];idx=before[2];r['before_io']={'leader':l,'state':before};save()
 c=conn(l);pid=q(c,'SELECT pg_backend_pid()')[0][0]
 q(c,'SET statement_timeout=15000');(out/f'node{l}.pid').write_text(str(pid)+'\n');(out/f'node{l}.trigger').touch()
 r['io_backend_pid']=pid;save()
 try:r['io_result']=q(c,'SELECT partdist.pg_raft_control_term_barrier(%s)',(term,))[0][0]
 except psycopg2.Error as e:r['io_sqlstate']=e.pgcode;r['io_error']=str(e)
 finally:(out/f'node{l}.trigger').unlink(missing_ok=True)
 c.close();c=None
 hits=(out/f'node{l}.hit').read_text();r['hits']=hits;assert any('pid='+str(pid) in line for line in hits.splitlines()),hits
 assert r.get('io_result',0)==0,r
 r['fenced']=state(l);assert r['fenced'][0]=='hardstate_error' and r['fenced'][2]==idx;save()
 ctl(l,'stop');run(['/work/inspect-control-prefix',str(root/f'node{l}'),str(idx)],'failed-read-durable-prefix');ctl(l,'start');injected.discard(l)
 for n in sorted(injected.copy()):ctl(n,'stop');ctl(n,'start')
 new,after=ready();r['recovered']={'leader':new,'state':after};end=time.monotonic()+120
 while True:
  r['all_states']={n:state(n) for n in ports};save()
  if all(s[2]>=after[2] and s[3]>=after[2] for s in r['all_states'].values()):break
  assert time.monotonic()<end;time.sleep(.5)
 assert all(sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0]==('on',0) for n in ports)
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out),'io_result':r.get('io_result'),'io_backend_pid':pid,'recovered':r['recovered']}))
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if a:a.close()
 if c:c.close()
 for n in (1,2,3):(out/f'node{n}.trigger').unlink(missing_ok=True)
 for n in sorted(injected.copy()):
  if n not in stopped:ctl(n,'stop')
  ctl(n,'start')
 for n in sorted(stopped.copy()):ctl(n,'start')
