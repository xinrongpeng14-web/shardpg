"""Install the batch exact-confirmation and bounded retry correction in the disposable fixture; verify retained committed prefix and configuration recovery."""
import hashlib,json,pathlib,socket,subprocess,time,struct
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin';source=pathlib.Path('/work/pg-raft-src-r111-batch-lookup')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/data-membership-r66-r2/result.json').read_text());assert prior['passed']
assert json.loads((root/'evidence/upgrade-bounded-verification-r69/result.json').read_text())['passed']
failure=json.loads((root/'evidence/data-membership-post-restart-r66/result.json').read_text());assert 'did not converge' in failure['error']
out=root/'evidence/upgrade-schema-guards-r111';out.mkdir(exist_ok=False);ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757};admitted=[1,2,3,49,51,57];stopped=set()
r={'scope':__doc__,'previous_requests':prior['requests'],'steps':[],'source_hashes':{},'prepared_before':{},'transient':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
poll_connections={}
def sql(n,query,args=(),auto=True):
 cached=auto and query.startswith('SELECT partdist.pg_raft_membership_status(')
 c=poll_connections.get(n) if cached else None
 if c is None or c.closed:c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=10,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r111-upgrade')
 if cached:poll_connections[n]=c
 c.autocommit=auto
 try:
  with c.cursor() as q:
   if args:q.execute(query,args)
   else:q.execute(query)
   return q.fetchall() if q.description else None
 finally:
  if not cached:c.close()
def run(args,label,postgres=False):
 p=subprocess.run((['runuser','-u','postgres','--'] if postgres else [])+args,capture_output=True,text=True,timeout=180);(out/(label+'.log')).write_text(p.stdout+p.stderr);r['steps'].append({'label':label,'code':p.returncode});save();assert p.returncode==0,label

def ctl(n,action):
 c=poll_connections.pop(n,None)
 if c:c.close()
 run(['env','PGPASSFILE='+str(root/('node47.pgpass' if n==47 else 'pgpass')),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60']+(['-m','fast','stop'] if action=='stop' else ['-l',str(root/f'node{n}/server.log'),'start']),str(len(r['steps']))+'-'+action+'-'+str(n),True)
 if action=='stop':stopped.add(n)
 else:stopped.discard(n)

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

def converge(label):
 deadline=time.monotonic()+600;stable=0
 while True:
  good=False
  try:
   m={str(n)+':'+str(g):sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for n in admitted for g in [0]+({2:[102010,102012],3:[102011,102012,102013],49:[102012,102013]}.get(n,[]))}
   route={n:sql(n,'SELECT primary_node,primary_term FROM partdist.partition_map WHERE partition_id=102012') for n in (1,2,3)}
   good=all(v and v['role'] in ('leader','follower') and v['last_log_index']==v['journal_commit_index']==v['last_applied'] for v in m.values())
   if good:
    a=m['2:102012'];leaders=[v for k,v in m.items() if k.endswith(':102012') and v['role']=='leader'];good=a['role']=='follower' and not a['local_voter'] and len(leaders)==1 and all(v['config_index']==198 and v['committed_voters']==[3,49] and v['learners']==[] for k,v in m.items() if k.endswith(':102012')) and all(x==[(leaders[0]['local_node'],leaders[0]['current_term'])] for x in route.values()) and sum(m[str(n)+':0']['role']=='leader' for n in admitted)==1 and sum(m[str(n)+':102013']['role']=='leader' for n in (3,49))==1
   r[label]={'memberships':m,'route':route};save()
  except psycopg2.Error as e:
   r['transient'].append({'phase':label,'code':e.pgcode,'message':str(e)[:800]});save()
  if good:
   if not stable:stable=time.monotonic()
   if time.monotonic()-stable>=20:return
  else:stable=0
  assert time.monotonic()<deadline,'cluster did not converge: '+label;time.sleep(3)
try:
 for name in ('src/raft_data_prefix.c','include/raft_data_prefix.h','src/raft_consensus.c','src/raft_apply.c','src/topology_monitor.c','src/raft_durable_log.c','include/raft_durable_log.h','src/pg_raft.c','include/pg_raft.h','Makefile'):
  b=(pathlib.Path('/source/pg-raft-src')/name).read_bytes();assert b==(source/name).read_bytes();r['source_hashes'][name]=hashlib.sha256(b).hexdigest()
 for name in ('src/pg_partdist.c','src/wal/partition_wal_writer.c','src/wal/partition_wal.c','include/partition_wal_writer.h','src/dtx/dtx_coordinator.c','src/wal/shard_fileset.c','src/replay/replay_worker.c','src/shard_clog.c','src/raft_boundary.c','src/wal/partwal_sync.c','include/partwal_sync.h','src/shardpg_ddl.c','sql/table_activation.sql','sql/node_admission.sql','src/replay/replay_schema.c','include/replay_schema.h','src/replay/shard_replay.c','sql/replica_schema.sql'):
  b=(pathlib.Path('/source/pg-partdist-src')/name).read_bytes();assert b==(pathlib.Path('/work/pg-partdist-src-r111-batch-lookup')/name).read_bytes();r['source_hashes']['partdist/'+name]=hashlib.sha256(b).hexdigest()
 already_stopped=all(not (root/f'node{n}/postmaster.pid').exists() for n in ports)
 if already_stopped:
  q=json.loads((root/'evidence/quiesce-r111/result.json').read_text());assert q['passed'] and all(not x for x in q['prepared'].values());r['prepared_before']=q['prepared'];stopped.update(ports)
 else:
  for n in ports:
   r['prepared_before'][n]=sql(n,'SELECT gid FROM pg_prepared_xacts',auto=False);assert not r['prepared_before'][n]
  for n in ports:ctl(n,'stop')
 r['before_prefix']={f'{n}:{g}':entries(root/f'node{n}/pg_raft_durable_log.{g}') for n,g in [(2,102012),(3,102012),(49,102012),(3,102013),(49,102013)]}
 save()
 run(['make','-C',str(source),'install','PG_CONFIG='+pg+'/pg_config'],'install-raft')
 run(['make','-C','/work/pg-partdist-src-r111-batch-lookup','install','PG_CONFIG='+pg+'/pg_config'],'install-partdist')

 for n in (1,2,49,3,47,51,57):ctl(n,'start')
 for n in ports:
  sql(n,"SET citus.enable_ddl_propagation=off;"+pathlib.Path('/source/pg-partdist-src/sql/node_admission.sql').read_text())
  sql(n,"SET citus.enable_ddl_propagation=off;"+pathlib.Path('/source/pg-partdist-src/sql/replica_schema.sql').read_text())
  sql(n,"SET citus.enable_ddl_propagation=off;"+pathlib.Path('/source/pg-partdist-src/sql/onboarding_readiness.sql').read_text())
  sql(n,"SET citus.enable_ddl_propagation=off;"+pathlib.Path('/source/pg-partdist-src/sql/learner_baseline.sql').read_text())
  sql(n,"SET citus.enable_ddl_propagation=off;"+pathlib.Path('/source/pg-partdist-src/sql/onboarding_prepare.sql').read_text())
  sql(n,"SET citus.enable_ddl_propagation=off;"+pathlib.Path('/source/pg-partdist-src/sql/table_activation.sql').read_text())
  sql(n,pathlib.Path('/source/pg-raft-src/sql/local_primary_recovery.sql').read_text())
  sql(n,pathlib.Path('/source/pg-raft-src/sql/original_replica_recovery.sql').read_text())
  sql(n,"SET citus.enable_ddl_propagation=off;"+pathlib.Path('/source/pg-partdist-src/sql/original_replica_recovery.sql').read_text())
  assert sql(n,"SELECT to_regprocedure('partdist.pg_raft_group_verify_replicas(bigint)') IS NOT NULL")[0][0]

 r['schema_preparations']=[]
 for n in (2,3,49):
  for gid,oid in sql(n,'SELECT global_shard_id,local_oid FROM partdist.shard_identity ORDER BY 1'):
   observation={'node':n,'group':gid,'oid':oid};r['schema_preparations'].append(observation);save()
   observation['prepared']=True
   observation['verified']=sql(n,'SELECT partdist.replay_schema_ready(%s::oid)',(oid,))[0][0]
   assert observation['prepared'] and observation['verified'];save()
 converge('first_recovery')
 r['vacu_prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)",auto=False)[0] for n in ports};assert all(x==('on',0) for x in r['vacu_prepared'].values())
 r['request_status']={n:{k:sql(n,'SELECT partdist.pg_raft_group_membership_request_status(102012,%s::uuid)',(prior['requests'][k],))[0][0] for k in ('promote','remove')} for n in (2,3,49)};assert all(v['state']=='final_committed' for x in r['request_status'].values() for v in x.values())
 for n,g in [(2,102012),(3,102012),(49,102012),(3,102013),(49,102013)]:
  after,ci=entries(root/f'node{n}/pg_raft_durable_log.{g}');before,cb=r['before_prefix'][f'{n}:{g}'];assert ci>=cb and all(after[k]==v for k,v in before.items() if k<=cb)
 assert all(r['first_recovery']['memberships'][f'{n}:102013']['config_index']==106 and r['first_recovery']['memberships'][f'{n}:102013']['committed_voters']==[3,49] for n in (3,49))
 r['committed_prefix_preserved']=True
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  f=root/f'node{n}/server.log'
  with f.open('rb') as h:h.seek(max(0,f.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(h.read())
 raise
finally:
 for c in poll_connections.values():c.close()
 for n in list(stopped):ctl(n,'start')
