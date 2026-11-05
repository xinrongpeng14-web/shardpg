"""Recover real committed configuration checkpoints after both source cleanups.
Normal restart of target51 only. Retained-prefix configuration snapshots are
checked against the original RDL; this is not full InstallSnapshot/compaction
or a real power-loss test. During this already planned restart, size target51
to its three real groups and verify a completed add-node retry at full
capacity. This fixture-only setting does not alter membership or identity.
"""
import hashlib,json,os,pathlib,socket,struct,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/cleanup-populated-target-r129/result.json').read_text())['passed']
business=json.loads((root/'evidence/business-vacu-r116/result.json').read_text())
out=root/'evidence/membership-restart-r130';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'restarts':[]};stopped=False
ports={1:18732,3:18734,49:18749,51:18751}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),
   connect_timeout=20,options='-c statement_timeout=600000 -c lock_timeout=2000',application_name='r130-membership-restart');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
def ctl(action):
 global stopped
 command=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),
  '/work/pg-install/bin/pg_ctl','-D',str(root/'node51'),'-w','-t','60']
 command+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node51/server.log'),'start']
 p=subprocess.run(command,capture_output=True,text=True,timeout=75)
 (out/(action+'.log')).write_text(p.stdout+p.stderr)
 r['restarts'].append({'command':command,'code':p.returncode});save();assert p.returncode==0
 stopped=action=='stop'
def prefix(group):
 b=(root/f'node51/pg_raft_durable_log.{group}').read_bytes();es={};commit=0
 version=struct.unpack_from('<I',b,8)[0];assert version==(3 if group==0 else 4)
 o=52 if version==3 else 64
 assert b[:8]==(b'SRLOG003' if version==3 else b'SRLOG004')
 while o<len(b):
  magic,kind,seq,idx,term,n,flags,crc=struct.unpack_from('<IIQQQIII',b,o)
  assert magic==0x314c4452 and o+44+n<=len(b)
  data=b[o+44:o+44+n];o+=44+n
  if kind==1:es[idx]=(term,hashlib.sha256(data).hexdigest())
  elif kind==2:es={k:v for k,v in es.items() if k<=idx}
  elif kind==3:commit=idx
  elif kind==4:raise AssertionError('unexpected physical snapshot/compaction')
 return {'commit':commit,'entries':{k:v for k,v in es.items() if k<=commit}}
def retry(n,s,args=()):
 deadline=time.monotonic()+900
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014','08006') and not (e.pgcode=='P0001' and 'stable committed data leader configuration' in str(e)):raise
  assert time.monotonic()<deadline,'recovery remains unavailable; retain original copies/history';time.sleep(5)
try:
 r['identity_before']=sql(51,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')
 r['config_before']={g:sql(51,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for g in (0,102012,102013)}
 r['retired_before']={g:sql(49,'SELECT partdist.pg_raft_local_incarnation_status(%s)',(g,))[0][0] for g in (102012,102013)}
 for g,m in r['config_before'].items():
  assert m['phase']=='stable' and m['configuration_snapshot_kind']=='retained_prefix_checkpoint'
  assert m['configuration_snapshot_index']==m['config_index'] and m['configuration_snapshot_term']==m['config_term']
  if g:assert m['committed_voters']==[3,51] and m['learners']==[]
 r['capacity_before']=sql(51,'SELECT partdist.node_group_capacity()')[0][0]
 assert r['capacity_before']['group_ids']==[0,102012,102013]
 r['node_identity_before']=sql(51,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
 sql(51,'ALTER SYSTEM SET pg_raft.max_groups=3')
 ctl('stop')
 r['disk_prefix_before']={g:prefix(g) for g in (0,102012,102013)};save()
 ctl('start')
 deadline=time.monotonic()+900
 while True:
  observed={g:sql(51,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for g in (0,102012,102013)}
  r['config_after']=observed;save()
  if all(m['role'] in ('leader','follower') and m['last_applied']==m['journal_commit_index']==m['last_log_index'] for m in observed.values()):break
  assert time.monotonic()<deadline,'configuration recovery did not converge';time.sleep(5)
 fields=('generation','config_index','config_term','phase','committed_voters','learners',
  'effective_old_voters','effective_new_voters','configuration_snapshot_kind','configuration_snapshot_index','configuration_snapshot_term')
 for g,m in observed.items():
  assert all(m[k]==r['config_before'][g][k] for k in fields),(g,m)
  before=r['disk_prefix_before'][g];after=prefix(g)
  assert after['commit']>=before['commit'] and all(after['entries'][k]==v for k,v in before['entries'].items())
 r['committed_prefix_preserved']=True
 r['capacity_after']=sql(51,'SELECT partdist.node_group_capacity()')[0][0]
 assert r['capacity_after']['group_ids']==[0,102012,102013]
 assert r['capacity_after']['groups']==r['capacity_after']['max_groups']==3
 assert r['capacity_after']['free_groups']==0
 command=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py',
  '--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres',
  '--psql','/work/pg-install/bin/psql','--timeout','600',
  'add-node','--host','127.0.0.1','--port','18751']
 at=time.time();p=subprocess.run(command,env=dict(os.environ,PGPASSFILE=str(root/'pgpass')),
  capture_output=True,text=True,timeout=660)
 (out/'cli-full-capacity-repeat.log').write_text(p.stdout+p.stderr)
 r['full_capacity_retry']={'command':command,'code':p.returncode,'seconds':time.time()-at};save()
 assert p.returncode==0,'completed add-node retry failed at exact full capacity'
 r['node_identity_after']=sql(51,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
 assert r['node_identity_after']==r['node_identity_before']
 assert sql(51,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')==r['identity_before']
 for g in (102012,102013):
  assert sql(49,'SELECT partdist.pg_raft_local_incarnation_status(%s)',(g,))[0][0]==r['retired_before'][g]
  assert not sql(49,'SELECT partdist.pg_raft_group_lifetime_status(%s)',(g,))[0][0]['present']
  deadline=time.monotonic()+900
  while True:
   members={n:sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for n in (3,51)}
   leaders=[n for n,m in members.items() if m['role']=='leader']
   if len(leaders)==1:
    leader=leaders[0];route=sql(1,'SELECT primary_node,primary_term FROM partdist.partition_map WHERE partition_id=%s::oid',(g,))[0]
    if route==(leader,members[leader]['current_term']):break
   assert time.monotonic()<deadline,'current leader route has not converged';time.sleep(5)
  r.setdefault('replica_proofs',{})[g]=retry(leader,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
  retry(1,'SELECT * FROM shardpg.sync_replica_route(%s)',(g,))
  rows=sql(leader,f'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_{g} WHERE id=%s',(business['chosen'][str(g)],))
  assert rows==[(business['chosen'][str(g)],256,business['payload_checksums'][str(g)])]
  r.setdefault('business_rows',{})[g]=rows;save()
 r['vacu']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count()")[0] for n in ports}
 assert all(v==('on',0,0) for v in r['vacu'].values())
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
finally:
 if stopped:ctl('start')
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
