"""Continue after r316 COMMIT and r349 ROLLBACK already returned. Read the
original rows once after verified restart; do not repeat either write. The
120-second PREPARE profile is explicit and is not the default-profile result.
"""
import hashlib,json,pathlib,socket,time,subprocess,struct,fcntl
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/business-resume-r349/result.json').read_text())
assert old.get('error') and old['committed'] and old['rolled_back'] and old['after_commit']
for name in ('upgrade-recovery-r365','install-branch-lookup-r370'):
 assert json.loads((root/'evidence'/name/'result.json').read_text())['passed']
orphan_test=json.loads((root/'evidence/orphan-read-live-r371/result.json').read_text())
assert orphan_test.get('error'), 'retain the short-budget reader failure separately'
out=root/'evidence/business-resume-r360';out.mkdir(exist_ok=False)
r={'scope':__doc__,'runtime':'r357 installed r359','original_commit':'business-normal-r316','original_rollback':'business-resume-r349','committed':True,'rolled_back':True,'chosen':old['chosen'],'known_separate_failure':'orphan-read-live-r371: direct helper lookup timed out; strict business visibility and all product recovery/cleanup guards remain enabled','calls':[]};read_connections={};ports={1:18732,2:18733,3:18734,47:18747,51:18751}
def save():
 p=out/'result.json.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def conn(n):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=300000 -c lock_timeout=2000',application_name='r360-rollback-read');c.autocommit=True;return c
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
try:
 settled()
 r['test_timeout_profile']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT setting FROM pg_settings WHERE name='shardpg.prepare_timeout_ms'),(SELECT setting FROM pg_settings WHERE name='shardpg.coordinate_timeout_ms')")[0] for n in ports}
 assert all(v[0:2]==('on','120000') for v in r['test_timeout_profile'].values());save()
 # Preserve the leaders actually elected by recovery. The previous commit
 # and rollback already exercised two distinct leaders; no extra transfer.
 r['proofs']={};r['actual_leaders']={}
 for g in (102012,102013):
  end=time.monotonic()+1200
  while True:
   n=readiness(1,'SELECT partdist.group_leader_now(%s,ARRAY[3,47,51])',(g,))[0][0]
   if n in (3,47,51):break
   assert time.monotonic()<end,'no recovered data leader';time.sleep(5)
  proof=readiness(n,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
  assert proof['state']=='voting_replicas_verified' and proof['committed_voters']==[3,47,51]
  r['proofs'][g]=proof;r['actual_leaders'][g]=n;save()
  readiness(1,'SELECT * FROM shardpg.sync_replica_route(%s)',(g,))
  end=time.monotonic()+1200
  while True:
   m=sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0]
   routed={node:sql(node,'SELECT primary_node,primary_term FROM partdist.partition_map WHERE partition_id=%s::oid',(g,))[0] for node in ports}
   r.setdefault('routes',{})[g]=routed;save()
   if m['role']=='leader' and all(v==(n,m['current_term']) for v in routed.values()):break
   assert time.monotonic()<end,'routing did not converge to actual leader';time.sleep(5)
 r['prefix_before']=snapshot();save()
 chosen=list(old['chosen'].values())
 r['after_rollback']=sql(1,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id',(chosen,));save()
 assert [list(v) for v in r['after_rollback']]==old['after_commit'],'committed data changed after original rollback'
 settled()
 r['prefix_after']=snapshot();preserved(r['prefix_before'],r['prefix_after']);save()
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  f=root/f'node{n}/server.log'
  with f.open('rb') as h:h.seek(max(0,f.stat().st_size-200000));(out/f'failure-node{n}.log').write_bytes(h.read())
 raise
finally:
 for connection in read_connections.values():connection.close()
