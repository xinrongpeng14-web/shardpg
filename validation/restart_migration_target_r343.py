"""Normal restart of populated migration target47 after r316's new commit/rollback.
Check its complete local recovery proof and retained membership/history, then
real business data, before allowing the original source cleanup request.
No process crash/power-loss or repeated business write is claimed.
"""
import fcntl,hashlib,json,pathlib,socket,struct,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/business-resume-r360/result.json').read_text());assert old['passed'] and old['committed'] and old['rolled_back']
out=root/'evidence/migration-target-restart-r343';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'commands':[]};cs={};ports={1:18732,2:18733,3:18734,47:18747,51:18751};stopped=False
retry=(None,'40001','55000','55P03','57014','08006','08001')
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  c=cs.get(n)
  if c is None or c.closed:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=240000 -c lock_timeout=2000',application_name='r343-target-restart');c.autocommit=True;cs[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};c=cs.pop(n,None)
  if c:c.close()
  raise
 finally:x['seconds']=time.time()-x['at'];save()
def ready(n,s,args=(),budget=1200):
 end=time.monotonic()+budget
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in retry or time.monotonic()>end:raise
   time.sleep(5)
def settled():
 end=time.monotonic()+1200
 while True:
  x={n:ready(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)")[0] for n in ports}
  r['transaction_cleanup']=x;save()
  if all(v==('on',0,0,0) for v in x.values()):return
  assert time.monotonic()<end,'original transactions still closing';time.sleep(5)
def membership(g):
 # A restarting group may report NULL while its original journal/identity
 # is still being restored. Preserve that observation and wait for evidence;
 # do not turn it into a Python indexing error or treat it as an empty group.
 end=time.monotonic()+1200
 while True:
  value=ready(47,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0]
  if isinstance(value,dict):return value
  assert time.monotonic()<end,('target membership recovery unavailable',g)
  time.sleep(5)
def prefix(g):
 directory=root/'node47'
 with (directory/f'.raft-group-{g:016x}.lock').open('rb') as lock:
  end=time.monotonic()+30
  while True:
   try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);break
   except BlockingIOError:assert time.monotonic()<end;time.sleep(.02)
  data=(directory/f'pg_raft_durable_log.{g}').read_bytes()
 assert data[:8]==b'SRLOG004';offset=64;entries={};commit=0
 while offset<len(data):
  magic,kind,seq,index,term,length,flags,crc=struct.unpack_from('<IIQQQIII',data,offset);assert magic==0x314c4452 and offset+44+length<=len(data)
  payload=data[offset+44:offset+44+length];offset+=44+length
  if kind==1:entries[index]=[term,hashlib.sha256(payload).hexdigest()]
  elif kind==2:entries={k:v for k,v in entries.items() if k<=index}
  elif kind==3:commit=index
  elif kind==4:raise AssertionError('unexpected full state snapshot')
 return {'commit':commit,'entries':{str(k):v for k,v in entries.items() if k<=commit}}
def ctl(action):
 global stopped
 c=cs.pop(47,None)
 if c:c.close()
 command=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),'/work/pg-install/bin/pg_ctl','-D',str(root/'node47'),'-w','-t','60']
 command+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node47/server.log'),'start']
 if action=='stop':stopped=True
 p=subprocess.run(command,capture_output=True,text=True,timeout=90);(out/(action+'.log')).write_text(p.stdout+p.stderr)
 r['commands'].append({'command':command,'code':p.returncode});save();assert p.returncode==0
 if action=='start':stopped=False
try:
 settled()
 r['identity_before']=ready(47,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
 r['shards_before']=ready(47,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')
 assert len(r['shards_before'])>=2
 r['membership_before']={g:membership(g) for g in (0,102012,102013)}
 r['prefix_before']={g:prefix(g) for g in (102012,102013)};save()
 ctl('stop');ctl('start')
 identity=ready(47,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
 for k in ('node_id','system_identifier','incarnation','cluster_uuid','state','genesis'):assert identity[k]==r['identity_before'][k]
 assert ready(47,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')==r['shards_before']
 for g,m in r['membership_before'].items():
  after=membership(g)
  for k in ('generation','config_index','config_term','phase','committed_voters','learners','effective_old_voters','effective_new_voters','configuration_snapshot_index','configuration_snapshot_term'):assert after[k]==m[k],(g,k)
  assert after['current_term']>=m['current_term']
 r['local_proofs']={}
 for g in (102012,102013):
  end=time.monotonic()+1200
  while True:
   proof=ready(47,'SELECT partdist.pg_raft_group_local_recovery_status(%s)',(g,))[0][0]
   r['local_proofs'][g]=proof;save()
   if proof.get('local_recovery_verified'):break
   assert time.monotonic()<end,'target local recovery remains incomplete';time.sleep(5)
  before=r['prefix_before'][g];after=prefix(g)
  assert after['commit']>=before['commit'] and all(after['entries'][k]==v for k,v in before['entries'].items())
 r['retained_history_and_identity']=True;save()
 r['all_voter_proofs']={}
 for g in (102012,102013):
  end=time.monotonic()+1200
  while True:
   try:
    leader=ready(1,'SELECT partdist.group_leader_now(%s,ARRAY[3,47,51])',(g,))[0][0]
    if leader not in (3,47,51):
     assert time.monotonic()<end,'no recovered data leader';time.sleep(5);continue
    proof=sql(leader,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
    assert proof['state']=='voting_replicas_verified' and proof['committed_voters']==[3,47,51]
    r['all_voter_proofs'][g]=proof;save();break
   except psycopg2.Error as e:
    if e.pgcode not in retry or time.monotonic()>end:raise
    time.sleep(5)
 # This is one fresh read transaction, never a repeat of r316's INSERT/UPDATE.
 chosen=list(old['chosen'].values())
 r['business_after_restart']=sql(1,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id',(chosen,))
 assert [list(v) for v in r['business_after_restart']]==old['after_rollback'];save()
 settled();r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
finally:
 if stopped:
  try:ctl('start')
  except BaseException as e:r['restore_error']=repr(e);save()
 for c in cs.values():c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
