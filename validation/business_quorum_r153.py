"""Actual three-voter groups with one stopped follower: VACU commit and rollback, independent committed RDL preservation, then follower restart and verified catchup. Normal process stop is not a power-loss test."""
import hashlib,json,pathlib,socket,time,subprocess,struct,fcntl
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/delivery-projection-r140-r2/result.json').read_text())['passed']
assert json.loads((root/'evidence/cli-node57-r139-resume2/result.json').read_text())['passed']
assert json.loads((root/'evidence/fresh-extension-r142-resume/result.json').read_text())['passed']
assert json.loads((root/'evidence/upgrade-recovery-r161/result.json').read_text())['passed']
assert json.loads((root/'evidence/abort-metadata-resume-r158/result.json').read_text())['passed']
previous=json.loads((root/'evidence/business-vacu-r142-r2/result.json').read_text())
assert previous.get('error') and not any(x['sql'].startswith(('BEGIN','INSERT','UPDATE','COMMIT')) for x in previous['calls'])
assert json.loads((root/'evidence/prepare-fault-replicas-r149/result.json').read_text())['passed']
assert json.loads((root/'evidence/native-r143-resume-r311/result.json').read_text())['passed']
out=root/'evidence/business-quorum-r153';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]};read_connections={};ports={1:18732,2:18733,3:18734,47:18747,51:18751}
def save():
 p=out/'result.json.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def conn(n):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=300000 -c lock_timeout=2000',application_name='r153-quorum-vacu');c.autocommit=True;return c
def execute(c,n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save();print(n,s,flush=True)
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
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
stopped=False

def ctl(action):
 global stopped
 command=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),
  '/work/pg-install/bin/pg_ctl','-D',str(root/'node47'),'-w','-t','60']
 command+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node47/server.log'),'start']
 if action=='stop':stopped=True
 p=subprocess.run(command,capture_output=True,text=True,timeout=90)
 (out/(action+'-47.log')).write_text(p.stdout+p.stderr)
 r.setdefault('commands',[]).append({'command':command,'code':p.returncode});save();assert p.returncode==0
 if action=='start':stopped=False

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

def snapshot():return {f'{n}:{g}':prefix(n,g) for n in (3,51) for g in (102012,102013)}
def preserved(old,new):
 for key,before in old.items():
  after=new[key];assert after['commit']>=before['commit'] and all(after['entries'][i]==v for i,v in before['entries'].items()),key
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
 # The standby to stop must be a follower in BOTH groups. A legitimate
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
 assert r['primary_at_write']=={102012:3,102013:51},'two live business participants and a stopped follower are required'
 r['pre_write_proofs']={}
 for g,n in r['primary_at_write'].items():
  r['pre_write_proofs'][g]=readiness(n,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
  readiness(1,'SELECT * FROM shardpg.sync_replica_route(%s)',(g,))
 assert all(m['committed_voters']==[3,47,51] for m in r['pre_write_proofs'].values())
 r['prefix_before']=snapshot();save()
 ctl('stop')
 r['one_follower_unavailable']=True;save()
 pairs=sql(1,"SELECT i,get_shard_id_for_distribution_column('public.r29_witness_probe'::regclass,i::bigint) FROM generate_series(1530001,1530040) i")
 chosen={g:next(i for i,s in pairs if s==g) for g in (102012,102013)};r['chosen']=chosen
 payload={g:''.join(hashlib.sha256(f'r153:{g}:{x}'.encode()).hexdigest() for x in range(4)) for g in chosen}
 r['payload_checksums']={g:hashlib.md5(p.encode()).hexdigest() for g,p in payload.items()}
 c=conn(1);r['driver_pid']=execute(c,1,'SELECT pg_backend_pid()')[0][0];save();execute(c,1,'BEGIN')
 # Absence checks belong to the same real distributed transaction as the
 # inserts; both participant branches still use the VACU handoff protocol.
 original=json.loads((root/'evidence/business-vacu-r147/result.json').read_text())
 assert execute(c,1,'SELECT count(*) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[])',(list(original['chosen'].values()),))==[(0,)]
 for g,i in chosen.items():assert execute(c,1,'SELECT count(*) FROM public.r29_witness_probe WHERE id=%s',(i,))[0][0]==0
 for g,i in chosen.items():execute(c,1,'INSERT INTO public.r29_witness_probe(id,payload) VALUES(%s,%s)',(i,payload[g]))
 r['commit_started']=True;save();execute(c,1,'COMMIT');r['committed']=True;save()
 r['prefix_after_commit']=snapshot();preserved(r['prefix_before'],r['prefix_after_commit']);save()
 expected=sorted((chosen[g],256,r['payload_checksums'][g]) for g in chosen)
 check='SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id'
 r['after_commit']=readiness(1,check,(list(chosen.values()),));assert r['after_commit']==expected
 execute(c,1,'BEGIN')
 for i in chosen.values():execute(c,1,"UPDATE public.r29_witness_probe SET payload='rolled-back-r153' WHERE id=%s",(i,))
 execute(c,1,'ROLLBACK');r['rolled_back']=True;save()
 r['after_rollback']=readiness(1,check,(list(chosen.values()),));assert r['after_rollback']==expected
 r['prefix_after_rollback']=snapshot();preserved(r['prefix_after_commit'],r['prefix_after_rollback']);save()
 c.close();c=None
 deadline=time.monotonic()+180
 while True:
  r['vacu_prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports if n!=47}
  if all(x==('on',0) for x in r['vacu_prepared'].values()):break
  assert time.monotonic()<deadline,'VACU transaction cleanup incomplete';time.sleep(2)
 ctl('start')
 r['catchup_after_restart']={}
 for g,n in r['primary_at_write'].items():
  r['catchup_after_restart'][g]=readiness(n,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
  assert r['catchup_after_restart'][g]['committed_voters']==[3,47,51]
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 if c:c.close()
 for n in ports:
  f=root/f'node{n}/server.log'
  with f.open('rb') as h:h.seek(max(0,f.stat().st_size-200000));(out/f'failure-node{n}.log').write_bytes(h.read())
 raise

finally:
 if stopped:
  try:ctl('start')
  except BaseException as e:r['restore_error']=repr(e);save()
 for connection in read_connections.values():connection.close()
