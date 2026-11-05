"""Real installed proposal idempotence, concurrent retries, transaction rollback/PREPARE and restart. Retains exact historical alias; no business-data/migration claim."""
import concurrent.futures, hashlib,json,pathlib,socket,struct,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin';gid=102012
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-data-membership-r66/result.json').read_text())['passed']
out=root/'evidence/parwal-dedup-r66-r2';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]};prepared=set();stopped=False

def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def connect(n=2):
 c=psycopg2.connect(host='127.0.0.1',port=18731+n,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=45000 -c lock_timeout=4000',application_name='r66-parwal-dedup');c.autocommit=True;return c

def sql(query,args=(),n=2):
 c=connect(n)
 try:
  with c.cursor() as q:q.execute(query,args);return q.fetchall() if q.description else None
 finally:c.close()
def state(n=2):return sql('SELECT partdist.pg_raft_membership_status(%s)',(gid,),n)[0][0]
def entries(path):
 b=path.read_bytes();o=64;es={};commit=0
 assert struct.unpack_from('<I',b,8)[0]==4
 while o<len(b):
  magic,kind,seq,idx,term,n,flags,crc=struct.unpack_from('<IIQQQIII',b,o);assert magic==0x314c4452 and o+44+n<=len(b)
  data=b[o+44:o+44+n];o+=44+n
  if kind==1:es[idx]=(term,hashlib.sha256(data).hexdigest())
  elif kind==2:es={k:v for k,v in es.items() if k<=idx}
  elif kind==3:commit=idx
  elif kind==4:raise AssertionError('unexpected physical snapshot')
 return es,commit

def propose(_):
 for attempt in range(8):
  try:return sql('SELECT partdist.pg_raft_data_propose(%s,45)',(gid,))[0][0]
  except psycopg2.Error as e:
   if e.pgcode not in ('55P03','57014'):raise
   time.sleep(.4)
 raise AssertionError('concurrent retry deadline')

def ctl(action):
 global stopped
 p=subprocess.run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/'node2'),'-w','-t','60']+(['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node2/server.log'),'start']),capture_output=True,text=True,timeout=75)
 (out/(action+'.log')).write_text(p.stdout+p.stderr);assert p.returncode==0;stopped=action=='stop'
try:
 r['before']=state();assert r['before']['role']=='leader' and r['before']['journal_commit_index']==r['before']['last_log_index']
 old,_=entries(root/'evidence/r64-offline-failure-files/pg_raft_durable_log.102012');live,_=entries(root/'node2/pg_raft_durable_log.102012')
 assert old[66]==old[67] and all(live[k]==v for k,v in old.items());r['old_committed_prefix_preserved']=True
 r['one']=propose(None);assert r['one']==66
 with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:r['concurrent']=list(pool.map(propose,range(12)))
 assert r['concurrent']==[66]*12
 c=connect()
 try:
  with c.cursor() as q:
   q.execute('BEGIN');q.execute('SELECT partdist.pg_raft_data_propose(%s,45)',(gid,));assert q.fetchone()[0]==66;q.execute('ROLLBACK')
   for outcome in ('COMMIT','ROLLBACK'):
    name='r66-dedup-'+outcome.lower();q.execute('BEGIN');q.execute('SELECT partdist.pg_raft_data_propose(%s,45)',(gid,));assert q.fetchone()[0]==66;q.execute('PREPARE TRANSACTION %s',(name,));prepared.add(name)
    q.execute('SELECT gid FROM pg_prepared_xacts WHERE gid=%s',(name,));assert q.fetchone()[0]==name
    q.execute(outcome+' PREPARED %s',(name,));prepared.discard(name)
 finally:c.close()
 r['after_calls']=state();assert r['after_calls']['last_log_index']==r['before']['last_log_index']
 r['rollback_and_both_prepared_outcomes']=True;save()
 ctl('stop');ctl('start');deadline=time.monotonic()+240
 while True:
  try:
   m=state();r['after_restart']=m;save()
   if m and m['role']=='leader' and m['last_log_index']==m['journal_commit_index']==m['last_applied']:break
  except psycopg2.Error as e:r['restart_transient']=str(e)[:600];save()
  assert time.monotonic()<deadline,'source did not recover';time.sleep(3)
 assert propose(None)==66
 final,_=entries(root/'node2/pg_raft_durable_log.102012');assert all(final[k]==v for k,v in old.items())
 r['vacu_prepared']={n:sql("SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)",n=n)[0] for n in (1,2,3)};assert all(x==('on',0) for x in r['vacu_prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'original_index':66,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in (1,2,3):(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-160000:])
 raise
finally:
 if stopped:ctl('start')
 # A failed prepared-outcome test retains its unresolved transaction as evidence.
 # A subsequent run must inspect and resolve this exact recorded test GID.
 if prepared:r['remaining_test_prepared']=sorted(prepared);save()
