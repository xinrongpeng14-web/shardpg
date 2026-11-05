"""Real initial data admission on fenced physical shards; not business migration acceptance."""
import hashlib,json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'data-initial-admission-r38';out.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734};groups={2:102010,3:102011}
r={'scope':'fenced real empty placements: explicit initial admission, singleton election, exact retries and normal restart; not business/migration evidence','calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=()):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=15);c.autocommit=True
 try:
  with c.cursor() as q:q.execute('SET statement_timeout=20000');q.execute(s,args);return q.fetchall()
 finally:c.close()
def call(n,s,args=()):
 item={'node':n,'query':s,'args':args}
 try:item['result']=sql(n,s,args);return item['result']
 except psycopg2.Error as e:item.update({'sqlstate':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint});raise
 finally:r['calls'].append(item);save()
def ctl(n,a):
 p=subprocess.run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60']+(['-m','fast','stop'] if a=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start']),capture_output=True,text=True,timeout=90)
 (out/f'{a}-{n}.log').write_text(p.stdout+p.stderr);assert p.returncode==0

def ready(n,g):
 deadline=time.monotonic()+120
 while True:
  m=sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0]
  state=sql(n,'SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=%s',(g,))[0]
  if m and m['local_voter'] and m['committed_voters']==[n] and state[0]=='leader':return m,state
  assert time.monotonic()<deadline,(n,g,m,state);time.sleep(.5)
try:
 r['before']={n:call(n,'SELECT partdist.pg_raft_group_bootstrap_allocated(%s)',(g,))[0][0] for n,g in groups.items()}
 assert all(v['state']=='prepared_nonvoting' for v in r['before'].values())
 for n,g in groups.items():
  original=(root/f'node{n}'/f'pg_raft_durable_log.{g}').read_bytes()
  try:call(n,'BEGIN; SELECT partdist.pg_raft_group_admit_initial(%s)',(g,));raise AssertionError('explicit transaction admitted')
  except psycopg2.Error as e:assert e.pgcode=='25001'
  assert (root/f'node{n}'/f'pg_raft_durable_log.{g}').read_bytes()==original
  v=call(n,'SELECT partdist.pg_raft_group_admit_initial(%s)',(g,))[0][0]
  assert v['state']=='initial_admitted' and v['already_admitted'] is False
  again=call(n,'SELECT partdist.pg_raft_group_admit_initial(%s)',(g,))[0][0];assert again['already_admitted'] is True
 r['admitted']={n:ready(n,g) for n,g in groups.items()};save()
 for n,g in groups.items():
  # The test entry checks real consensus activation only; it is not business WAL evidence.
  idx=call(n,"SELECT partdist.pg_raft_group_propose(%s,'OP_NOOP','{}')",(g,))[0][0];assert idx>0
  deadline=time.monotonic()+120
  while True:
   m=sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0]
   if m and m['journal_commit_index']>=idx and m['last_applied']>=idx:break
   assert time.monotonic()<deadline,m;time.sleep(.5)
  r.setdefault('committed',{})[n]={'index':idx,'status':m};save()
  ctl(n,'stop');r.setdefault('stopped_hashes',{})[n]={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in (root/f'node{n}').iterdir() if p.is_file() and p.name.endswith('.'+str(g))};save();ctl(n,'start')
  r.setdefault('restarted',{})[n]=ready(n,g)
  after=call(n,'SELECT partdist.pg_raft_group_admit_initial(%s)',(g,))[0][0];assert after['already_admitted']
  assert r['restarted'][n][0]['journal_commit_index']>=idx and r['restarted'][n][0]['last_applied']>=idx
 r['vacu']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports}
 assert all(v==('on',0) for v in r['vacu'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}'/'server.log').read_bytes()[-100000:])
 raise
