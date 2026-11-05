"""Recover the actually migrated primary after r66's failed restart. Install source/SQL only in the marked seven-node fixture; retain all committed member and data history."""
import hashlib,json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin';source=pathlib.Path('/work/pg-raft-src-r67-local-origin')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/data-membership-r66-r2/result.json').read_text());assert prior['passed']
failure=json.loads((root/'evidence/data-membership-post-restart-r66/result.json').read_text());assert 'did not converge' in failure['error']
out=root/'evidence/upgrade-local-origin-r67';out.mkdir(exist_ok=False);ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757};admitted=[1,2,3,49,51,57];stopped=set()
r={'scope':__doc__,'previous_requests':prior['requests'],'steps':[],'source_hashes':{},'prepared_before':{},'transient':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,query,args=(),auto=True):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=10,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r67-upgrade');c.autocommit=auto
 try:
  with c.cursor() as q:q.execute(query,args);return q.fetchall() if q.description else None
 finally:c.close()
def run(args,label,postgres=False):
 p=subprocess.run((['runuser','-u','postgres','--'] if postgres else [])+args,capture_output=True,text=True,timeout=180);(out/(label+'.log')).write_text(p.stdout+p.stderr);r['steps'].append({'label':label,'code':p.returncode});save();assert p.returncode==0,label

def ctl(n,action):
 run(['env','PGPASSFILE='+str(root/('node47.pgpass' if n==47 else 'pgpass')),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60']+(['-m','fast','stop'] if action=='stop' else ['-l',str(root/f'node{n}/server.log'),'start']),str(len(r['steps']))+'-'+action+'-'+str(n),True)
 if action=='stop':stopped.add(n)
 else:stopped.discard(n)

def converge(label):
 deadline=time.monotonic()+360;stable=0
 while True:
  good=False
  try:
   m={str(n)+':'+str(g):sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for n in admitted for g in [0]+({2:[102010,102012],3:[102011,102012,102013]}.get(n,[]))}
   route={n:sql(n,'SELECT primary_node,primary_term FROM partdist.partition_map WHERE partition_id=102012') for n in (1,2,3)}
   good=all(v and v['role'] in ('leader','follower') and v['last_log_index']==v['journal_commit_index']==v['last_applied'] for v in m.values())
   if good:
    a,b=m['2:102012'],m['3:102012'];good=a['role']=='follower' and not a['local_voter'] and a['config_index']==76 and b['role']=='leader' and b['local_voter'] and b['config_index']==76 and b['current_term']>24 and all(x==[(3,b['current_term'])] for x in route.values()) and sum(m[str(n)+':0']['role']=='leader' for n in admitted)==1
   r[label]={'memberships':m,'route':route};save()
  except psycopg2.Error as e:
   r['transient'].append({'phase':label,'code':e.pgcode,'message':str(e)[:800]});save()
  if good:
   if not stable:stable=time.monotonic()
   if time.monotonic()-stable>=20:return
  else:stable=0
  assert time.monotonic()<deadline,'cluster did not converge: '+label;time.sleep(3)
try:
 for name in ('src/raft_consensus.c','sql/local_primary_recovery.sql','sql/pg_raft--1.0.sql','Makefile'):
  b=(pathlib.Path('/source/pg-raft-src')/name).read_bytes();assert b==(source/name).read_bytes();r['source_hashes'][name]=hashlib.sha256(b).hexdigest()
 for name in ('src/replay/replay_checkpoint.c',):
  b=(pathlib.Path('/source/pg-partdist-src')/name).read_bytes();assert b==(pathlib.Path('/work/pg-partdist-r67-checkpoint')/name).read_bytes();r['source_hashes']['partdist/'+name]=hashlib.sha256(b).hexdigest()
 already_stopped=all(not (root/f'node{n}/postmaster.pid').exists() for n in ports)
 if already_stopped:
  q=json.loads((root/'evidence/quiesce-r67/result.json').read_text());assert q['passed'] and all(not x for x in q['prepared'].values());r['prepared_before']=q['prepared'];stopped.update(ports)
 else:
  for n in ports:
   r['prepared_before'][n]=sql(n,'SELECT gid FROM pg_prepared_xacts',auto=False);assert not r['prepared_before'][n]
  for n in ports:ctl(n,'stop')
 save()
 run(['make','-C',str(source),'install','PG_CONFIG='+pg+'/pg_config'],'install')
 run(['make','-C','/work/pg-partdist-r67-checkpoint','install','PG_CONFIG='+pg+'/pg_config'],'install-partdist')
 for n in ports:ctl(n,'start')
 code=pathlib.Path('/source/pg-raft-src/sql/local_primary_recovery.sql').read_text()
 for n in ports:sql(n,code)
 converge('first_recovery')
 r['bound']=sql(3,'SELECT partdist.pg_raft_group_committed_plsn(102012)')[0][0]
 r['positive_proof']=sql(3,'SELECT partdist.pg_raft_group_local_primary_ready(102012,26300,%s)',(r['bound'],))[0][0];assert r['positive_proof'] is True
 r['wrong_oid']=sql(3,'SELECT partdist.pg_raft_group_local_primary_ready(102012,26233,%s)',(r['bound'],))[0][0];assert r['wrong_oid'] is False
 r['wrong_bound']=sql(3,'SELECT partdist.pg_raft_group_local_primary_ready(102012,26300,%s)',(r['bound']+1,))[0][0];assert r['wrong_bound'] is False
 r['removed_source_proof']=sql(2,'SELECT partdist.pg_raft_group_local_primary_ready(102012,18060,%s)',(r['bound'],))[0][0];assert r['removed_source_proof'] is False
 save();ctl(3,'stop');ctl(3,'start');converge('second_recovery')
 r['vacu_prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)",auto=False)[0] for n in ports};assert all(x==('on',0) for x in r['vacu_prepared'].values())
 r['request_status']={n:{k:sql(n,'SELECT partdist.pg_raft_group_membership_request_status(102012,%s::uuid)',(prior['requests'][k],))[0][0] for k in ('promote','remove')} for n in (2,3)};assert all(v['state']=='final_committed' for x in r['request_status'].values() for v in x.values())
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-180000:])
 raise
finally:
 for n in list(stopped):ctl(n,'start')
