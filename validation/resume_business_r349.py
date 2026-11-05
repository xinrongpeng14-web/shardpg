"""Resume r316 after its write COMMIT returned but follow-up reads timed out. Never repeat INSERT or COMMIT. Verify original data once per read phase, exercise the still-unrun rollback, and retain all three journals before migration cleanup."""
import hashlib,json,pathlib,socket,time,subprocess,struct,fcntl
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
original_write=json.loads((root/'evidence/business-normal-r316/result.json').read_text())
assert original_write.get('error') and original_write['committed'] and not original_write.get('rolled_back')
assert json.loads((root/'evidence/upgrade-recovery-r347/result.json').read_text())['passed']
out=root/'evidence/business-resume-r349';out.mkdir(exist_ok=False)
r={'scope':__doc__,'runtime':'r342 heartbeat/prefix proof; r347 install','original_write_evidence':'business-normal-r316','committed':True,'calls':[]};read_connections={};ports={1:18732,2:18733,3:18734,47:18747,51:18751}
def save():
 p=out/'result.json.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def conn(n):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=300000 -c lock_timeout=2000',application_name='r349-normal-resume');c.autocommit=True;return c
def execute(c,n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save();print(n,s,flush=True)
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint,'context':e.diag.context};raise
 finally:x['seconds']=time.time()-x['at'];save()
def sql(n,s,args=()):
 c=read_connections.get(n)
 if c is None or c.closed:c=conn(n);read_connections[n]=c
 try:return execute(c,n,s,args)
 except psycopg2.Error:
  c.close();read_connections.pop(n,None);raise
def readiness(n,s,args=()):
 deadline=time.monotonic()+300
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in (None,'40001','55000','55P03','57014','08006','08001'):raise
   assert time.monotonic()<deadline,'readiness did not converge: '+str(e)
   time.sleep(3)

def prefix(n,g):
 # Use the same permanent manifest flock as every production writer. Only
 # read the independent file; never repair a partial tail in this fixture.
 directory=root/f'node{n}'
 with (directory/f'.raft-group-{g:016x}.lock').open('rb') as lock:
  deadline=time.monotonic()+30
  while True:
   try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);break
   except BlockingIOError:
    assert time.monotonic()<deadline,'journal reader lock unavailable';time.sleep(.02)
  data=(directory/f'pg_raft_durable_log.{g}').read_bytes()
 assert data[:8]==b'SRLOG004';offset=64;entries={};commit=0
 while offset<len(data):
  magic,kind,sequence,index,term,length,flags,crc=struct.unpack_from('<IIQQQIII',data,offset)
  assert magic==0x314c4452 and offset+44+length<=len(data)
  payload=data[offset+44:offset+44+length];offset+=44+length
  if kind==1:entries[index]=(term,hashlib.sha256(payload).hexdigest())
  elif kind==2:entries={k:v for k,v in entries.items() if k<=index}
  elif kind==3:commit=index
  elif kind==4:raise AssertionError('full snapshot not part of this fixture')
 return {'commit':commit,'entries':{k:v for k,v in entries.items() if k<=commit}}

def snapshot():return {f'{n}:{g}':prefix(n,g) for n in (3,47,51) for g in (102012,102013)}
def preserved(old,new):
 for key,before in old.items():
  after=new[key];assert after['commit']>=before['commit'] and all(after['entries'][i]==v for i,v in before['entries'].items()),key
def settled():
 deadline=time.monotonic()+900
 while True:
  states={n:readiness(n,'SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)')[0] for n in ports}
  r.setdefault('cleanup_observations',[]).append({'at':time.time(),'nodes':states});save()
  if all(v==(0,0,0) for v in states.values()):return
  assert time.monotonic()<deadline,'original autonomous transaction cleanup remains pending';time.sleep(5)
c=None
try:
 r['vacu_before']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)")[0] for n in ports};assert all(x==('on',0,0,0) for x in r['vacu_before'].values())
 # Startup can elect a new leader while the committed routing projection
 # still names the previous term. Observe real consensus and route convergence
 # before choosing the two-worker transaction topology; never edit that route.
 deadline=time.monotonic()+1200
 while True:
  members={g:{n:sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for n in (3,47,51)} for g in (102012,102013)}
  all_routes={n:{g:sql(n,'SELECT primary_node,primary_term FROM partdist.partition_map WHERE partition_id=%s::oid',(g,))[0] for g in members} for n in ports}
  routes=all_routes[1]
  controls={n:sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in ports}
  boundaries={(m['current_term'],m['last_applied'],m['journal_commit_index'],m['last_log_index']) for m in controls.values()}
  ready=len(boundaries)==1 and all(m['last_applied']==m['journal_commit_index']==m['last_log_index'] for m in controls.values())
  ready=ready and all(rs==routes for rs in all_routes.values())
  for g,ms in members.items():
   leaders=[n for n,m in ms.items() if m['role']=='leader']
   ready=ready and len(leaders)==1
   if len(leaders)==1:
    n=leaders[0];term=ms[n]['current_term']
    ready=ready and routes[g]==(n,term) and all(m['leader_node']==n and m['current_term']==term and m['last_applied']==m['journal_commit_index']==m['last_log_index'] for m in ms.values())
  r['startup_route_observation']={'members':members,'routes':routes,'all_routes':all_routes,'control':controls};save()
  if ready:break
  assert time.monotonic()<deadline,'actual leadership and routing did not converge';time.sleep(5)
 r['primary_before']={g:sql(1,'SELECT primary_node FROM partdist.partition_map WHERE partition_id=%s::oid',(g,))[0][0] for g in (102012,102013)}
 # Keep two distinct business participant leaders before migration. A legitimate
 # startup election can choose node47; use the real transfer protocol after
 # the full physical proof, never manufacture a route or change peer arrays.
 for group,target in ((102012,3),(102013,51)):
  source=sql(1,'SELECT primary_node FROM partdist.partition_map WHERE partition_id=%s::oid',(group,))[0][0]
  if source==target:continue
  move={'group':group,'source':source,'target':target};r.setdefault('planned_transfers',[]).append(move);save()
  move['before_proof']=readiness(source,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(group,))[0][0];save()
  move['reply']=sql(source,'SELECT partdist.pg_raft_group_transfer_leader(%s,%s,90000)',(group,target))[0][0];save()
  deadline=time.monotonic()+300
  while True:
   current=sql(target,'SELECT partdist.pg_raft_membership_status(%s)',(group,))[0][0]
   routed=sql(1,'SELECT primary_node FROM partdist.partition_map WHERE partition_id=%s::oid',(group,))[0][0]
   if current['role']=='leader' and current['last_applied']==current['journal_commit_index']==current['last_log_index'] and routed==target:break
   assert time.monotonic()<deadline,'planned primary transfer did not converge';time.sleep(3)
  move['after_proof']=readiness(target,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(group,))[0][0]
  move['route']=readiness(1,'SELECT * FROM shardpg.sync_replica_route(%s)',(group,));save()
 r['primary_at_write']={g:sql(1,'SELECT primary_node FROM partdist.partition_map WHERE partition_id=%s::oid',(g,))[0][0] for g in (102012,102013)}
 assert r['primary_at_write']=={102012:3,102013:51},'two distinct live business participants are required'
 r['pre_write_proofs']={}
 for g,n in r['primary_at_write'].items():
  r['pre_write_proofs'][g]=readiness(n,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
  readiness(1,'SELECT * FROM shardpg.sync_replica_route(%s)',(g,))
 assert all(m['committed_voters']==[3,47,51] for m in r['pre_write_proofs'].values())
 r['prefix_before']=snapshot();save()
 r['all_nodes_online']={n:sql(n,'SELECT pg_postmaster_start_time()')[0][0] for n in ports};save()
 chosen={int(k):v for k,v in original_write['chosen'].items()};r['chosen']=chosen
 r['payload_checksums']=original_write['payload_checksums']
 expected=sorted((chosen[g],256,r['payload_checksums'][str(g)]) for g in chosen)
 check='SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id'
 # One actual read attempt. A lost control reply stops this run for original
 # outcome inspection rather than generating more unresolved read branches.
 r['after_commit']=sql(1,check,(list(chosen.values()),));assert r['after_commit']==expected;save()
 settled()
 r['prefix_after_commit']=snapshot();preserved(r['prefix_before'],r['prefix_after_commit']);save()
 c=conn(1);r['driver_pid']=execute(c,1,'SELECT pg_backend_pid()')[0][0];save();execute(c,1,'BEGIN')
 for i in chosen.values():execute(c,1,"UPDATE public.r29_witness_probe SET payload='rolled-back-r349' WHERE id=%s",(i,))
 execute(c,1,'ROLLBACK');r['rolled_back']=True;save()
 settled()
 r['after_rollback']=sql(1,check,(list(chosen.values()),));assert r['after_rollback']==expected
 r['prefix_after_rollback']=snapshot();preserved(r['prefix_after_commit'],r['prefix_after_rollback']);save()
 c.close();c=None
 settled()
 r['catchup_all_online']={}
 for g,n in r['primary_at_write'].items():
  r['catchup_all_online'][g]=readiness(n,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
  assert r['catchup_all_online'][g]['committed_voters']==[3,47,51]
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 if c:c.close()
 for n in ports:
  f=root/f'node{n}/server.log'
  with f.open('rb') as h:h.seek(max(0,f.stat().st_size-200000));(out/f'failure-node{n}.log').write_bytes(h.read())
 raise

finally:
 for connection in read_connections.values():connection.close()
