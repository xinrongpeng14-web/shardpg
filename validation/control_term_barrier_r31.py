"""Election without a user proposal, before/after the current-term barrier.
Only the named disposable container. Process restarts, not power loss.
"""
import json,pathlib,socket,subprocess,sys,time,concurrent.futures
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin';mode=sys.argv[1]
assert mode in ('before','after') and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/('control-term-barrier-r31-'+mode+('-r3' if mode=='after' else '-r2'));out.mkdir(exist_ok=False)
r={'mode':mode,'scope':'control NOOP current-term barrier; no membership changes or business writes','steps':[]};stopped=set()
ports={1:18732,2:18733,3:18734,49:18749,51:18751,57:18757}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=()):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',connect_timeout=15,passfile=str(root/'pgpass'));c.autocommit=True
 try:
  with c.cursor() as q:q.execute('SET statement_timeout=15000');q.execute(s,args);return q.fetchall() if q.description else []
 finally:c.close()
def state(n):return sql(n,'SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
def ctl(n,action):
 cmd=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','45']+(['-m','fast','stop'] if action=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start'])
 p=subprocess.run(cmd,text=True,capture_output=True,timeout=55);(out/f'{len(r["steps"]):02}-{action}-{n}.log').write_text(p.stdout+p.stderr)
 r['steps'].append({'node':n,'action':action,'code':p.returncode});save();assert p.returncode==0
 if action=='stop':stopped.add(n)
 else:stopped.discard(n)
def waitleader(nodes):
 end=time.monotonic()+90
 while True:
  states={n:state(n) for n in nodes};leaders=[n for n,s in states.items() if s[0]=='leader']
  if len(leaders)==1:return leaders[0],states
  assert time.monotonic()<end,states;time.sleep(.5)
def prefix(n,index,label):
 p=subprocess.run(['/work/inspect-control-prefix',str(root/f'node{n}'),str(index)],text=True,capture_output=True,timeout=30)
 (out/(label+'.txt')).write_text(p.stdout+p.stderr);assert p.returncode==0,p.stderr
 return p.stdout.splitlines()[1:]
try:
 l,states=waitleader((1,2,3));before=states[l];assert before[2]==before[4]
 r['before']=states;r['old_leader']=l;save();ctl(l,'stop')
 new,states=waitleader([n for n in (1,2,3) if n!=l]);r['new_leader']=new;r['elected']=states;save()
 assert states[new][1]>before[1]
 end=time.monotonic()+(12 if mode=='before' else 90)
 while True:
  s=state(new);r['latest']=s;save()
  if mode=='after' and s[2]>before[2] and s[2]==s[4]:break
  if time.monotonic()>=end:
   if mode=='before':break
   raise AssertionError(('no automatic current term commitment',s))
  time.sleep(.4)
 idx=s[2];r['index']=idx;r['term']=s[1]
 if mode=='before':
  assert idx==before[2]
 else:
  term=s[1];r['parallel_retries']=[]
  with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
   r['parallel_retries']=list(pool.map(lambda _:sql(new,'SELECT partdist.pg_raft_control_term_barrier(%s)',(term,))[0][0],range(8)))
  assert all(v==idx for v in r['parallel_retries'])
  # Simulate an ignored successful reply: the caller discards it and reconnects.
  sql(new,'SELECT partdist.pg_raft_control_term_barrier(%s)',(term,))
  assert sql(new,'SELECT partdist.pg_raft_control_term_barrier(%s)',(term,))[0][0]==idx
  r['stale']=sql(new,'SELECT partdist.pg_raft_control_term_barrier(%s)',(term-1,))[0][0]
  other=next(n for n in (1,2,3) if n not in (l,new));r['follower']=sql(other,'SELECT partdist.pg_raft_control_term_barrier(%s)',(term,))[0][0]
  assert r['stale']==0 and r['follower']==0 and state(new)[4]==idx
 ctl(new,'stop');rows=prefix(new,idx,'stopped-authoritative-prefix');r['committed_term']=int(rows[-1].split()[1]);assert (r['committed_term']==s[1] if mode=='after' else r['committed_term']<s[1]);save();ctl(new,'start')
 ctl(l,'start');end=time.monotonic()+90
 while True:
  r['recovered']={n:state(n) for n in ports};save()
  if all(v[2]>=idx and v[3]>=idx for v in r['recovered'].values()):break
  assert time.monotonic()<end;time.sleep(.5)
 assert all(sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0]==('on',0) for n in ports)
 r['passed']=True;save();print(json.dumps({'passed':True,'mode':mode,'index':idx,'term':s[1],'committed_term':r['committed_term'],'evidence':str(out)}))
except BaseException as e:r['error']=repr(e);save();raise
finally:
 for n in list(stopped):ctl(n,'start')
