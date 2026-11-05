"""Actual all-voter abort metadata repair on the original nonempty replicas.
Check production SQL policy with actual observations and rejected mutations;
then inject replay errors before and after durable slot write, keep original
warnings, and resume through the same committed repair record. No file/slot,
peer, cursor or business data is edited. Simulated errors are not power loss.
"""
import ast,copy,fcntl,hashlib,json,pathlib,re,socket,struct,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
upgrade=json.loads((root/'evidence/upgrade-recovery-r157/result.json').read_text());assert upgrade['passed']
prior=json.loads((root/'evidence/peer-warning-recovery-r152-r2/result.json').read_text());assert prior.get('error') and len(prior['negative'])==8
assert json.loads((root/'evidence/abort-metadata-recovery-r156-r2/result.json').read_text())['observation_fence_retained']
assert json.loads((root/'evidence/journal-lock-live-r157/result.json').read_text())['passed']
out=root/'evidence/abort-metadata-recovery-r157';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'policy':[],'original':prior['original'],'faults':[]};connections={}
ports={1:18732,3:18734,51:18751};oids={(3,102012):26300,(51,102012):18689,(3,102013):26233,(51,102013):18496}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  c=connections.get(n)
  if c is None or c.closed:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=30,options='-c statement_timeout=240000 -c lock_timeout=2000',application_name='r157-abort-metadata');c.autocommit=True;connections[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':str(e)};raise
 finally:x['seconds']=time.time()-x['at'];save()
def ready(n,s,args=(),seconds=900):
 end=time.monotonic()+seconds
 while True:
  try:
   value=sql(n,s,args)
   if value==[(None,)] and ('pg_raft_membership_status' in s or 'handover_peer_observation' in s):
    assert time.monotonic()<end,'recovery diagnostic stayed unavailable (NULL), preserve history'
    time.sleep(5);continue
   return value
  except psycopg2.Error as e:
   if e.pgcode not in (None,'55000','55P03','57014','08006','XX000') or time.monotonic()>end:raise
   time.sleep(5)
def slot(n,g):
 xid=36865 if g==102012 else 32769;p=root/f'node{n}/pg_shard_clog/{oids[n,g]}/{xid>>20:08X}'
 with p.open('rb') as f:f.seek((xid%(1<<20))*32);return list(struct.unpack('<QQQII',f.read(32)))
def warnings_retained():
 for old in r['original'].values():
  p=root/f'node{old["node"]}/pg_parwal/{old["oid"]}/diverged'
  assert p.exists() and hashlib.sha256(p.read_bytes()).hexdigest()==old['sha256'],str(p)
def faults(observation,replay):
 for n in (3,51):
  p=root/f'node{n}/postgresql.auto.conf';s=p.read_text()
  s=re.sub(r"\n# r157 isolated observation fault\nshardpg.test_replica_observation_fault = '[0-4]'\n",'',s)
  s=re.sub(r"\n# r157 isolated abort metadata replay fault\nshardpg.test_abort_metadata_fault = '[0-2]'\n",'',s)
  if observation:s+=f"\n# r157 isolated observation fault\nshardpg.test_replica_observation_fault = '{observation}'\n"
  if replay:s+=f"\n# r157 isolated abort metadata replay fault\nshardpg.test_abort_metadata_fault = '{replay}'\n"
  p.write_text(s);sql(n,'SELECT pg_reload_conf()')
  # Existing observer sessions may have a SET override: reset it explicitly.
  sql(n,'RESET shardpg.test_replica_observation_fault')
  end=time.monotonic()+45
  while sql(n,"SELECT current_setting('shardpg.test_replica_observation_fault'),current_setting('shardpg.test_abort_metadata_fault')")!=[(str(observation),str(replay))]:
   assert time.monotonic()<end;time.sleep(1)
 r['faults'].append({'observation':observation,'replay':replay,'at':time.time()});save()
def prefix(n,g):
 d=root/f'node{n}'
 with (d/f'.raft-group-{g:016x}.lock').open('rb') as lock:
  end=time.monotonic()+30
  while True:
   try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);break
   except BlockingIOError:assert time.monotonic()<end;time.sleep(.02)
  b=(d/f'pg_raft_durable_log.{g}').read_bytes()
 assert b[:8]==b'SRLOG004';o=64;es={};commit=0
 while o<len(b):
  magic,kind,seq,idx,term,length,flags,crc=struct.unpack_from('<IIQQQIII',b,o);assert magic==0x314c4452 and o+44+length<=len(b)
  data=b[o+44:o+44+length];o+=44+length
  if kind==1:es[idx]=(term,hashlib.sha256(data).hexdigest())
  elif kind==2:es={k:v for k,v in es.items() if k<=idx}
  elif kind==3:commit=idx
  elif kind==4:raise AssertionError('unexpected full snapshot')
 return {'commit':commit,'entries':{k:v for k,v in es.items() if k<=commit}}
def records(n,g):
 found=[]
 for p in sorted((root/f'node{n}/pg_parwal/{oids[n,g]}').iterdir()):
  if len(p.name)!=24:continue
  with p.open('rb') as f:
   h=f.read(40)
   while len(h)==40:
    magic,part,lsn,plsn,rm,info,version,flags,length,gxid=struct.unpack('<IIQQBBBBIQ',h);assert magic==0x50415254
    b=f.read(length);assert len(b)==length
    if flags&4 and info==10:found.append({'plsn':plsn,'payload_hex':b.hex()})
    h=f.read(40)
 return found
def log_contains(n,message,start):
 p=root/f'node{n}/server.log'
 with p.open('rb') as f:f.seek(start);return message.encode() in f.read()
def kick_follower(n,g):
 try:sql(n,'SELECT partdist.pg_raft_group_local_recovery_status(%s)',(g,))
 except psycopg2.Error as e:
  if e.pgcode not in ('55000','XX000','55P03','57014','08006'):raise
cleaned=False;faults_started=False
try:
 warnings_retained()
 r['prefix_before']={f'{n}:{g}':prefix(n,g) for n in (3,51) for g in (102012,102013)}
 r['slots_before']={f'{n}:{g}':slot(n,g) for n in (3,51) for g in (102012,102013)};save()
 for leader,g in ((3,102012),(51,102013)):
  m=ready(leader,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0]
  if m['role']!='leader':
   old=m['leader_node'];assert old in (3,51) and old!=leader
   assert ready(old,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]['state']=='voting_replicas_verified'
   ready(old,'SELECT partdist.pg_raft_group_transfer_leader(%s,%s,90000)',(g,leader))
  end=time.monotonic()+600
  while True:
   ms={n:ready(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for n in (3,51)}
   if ms[leader]['role']=='leader' and all(m['leader_node']==leader and m['last_applied']==m['journal_commit_index']==m['last_log_index'] for m in ms.values()):break
   assert time.monotonic()<end;time.sleep(5)
 r['observations']={}
 for n in (3,51):
  sql(n,'SET shardpg.test_replica_observation_fault=0')
  for g in (102012,102013):r['observations'][f'{n}:{g}']=ready(n,'SELECT partdist.handover_peer_observation(%s)',(g,))[0][0];save()
 # Execute the exact production policy; these mutation checks are a SQL
 # component check, distinct from the actual protocol/fault steps below.
 source=pathlib.Path('/source/pg-raft-src/src/raft_consensus.c').read_text()
 assert hashlib.sha256(source.encode()).hexdigest()==upgrade['source_hashes']['pg-raft-src/src/raft_consensus.c']
 fragment=source.split('static const char *abort_metadata_peer_policy =',1)[1].split(';',1)[0]
 policy=''.join(ast.literal_eval(s) for s in re.findall(r'"(?:[^"\\]|\\.)*"',fragment))
 sql(1,'PREPARE r157_policy(jsonb,jsonb,integer) AS '+policy)
 def check(label,a,b,want):
  got=sql(1,'EXECUTE r157_policy(%s,%s,3)',(json.dumps(a),json.dumps(b)))[0][0]
  r['policy'].append({'label':label,'expected':want,'actual':got});save();assert (got is True)==want,label
 for leader,g in ((3,102012),(51,102013)):
  a=r['observations'][f'{leader}:{g}'];b=r['observations'][f'{54-leader}:{g}']
  check(f'{g}-actual-missing-start',a,b,True);check(f'{g}-reverse-source',b,a,False);check(f'{g}-already-identical',a,a,True)
  key=str(36865 if g==102012 else 32769)
  for name in ('different_nonzero','missing_slots','unsupported_decoder','changed_page','missing_digest','unexplained_full_digest'):
   bad=copy.deepcopy(b)
   if name=='different_nonzero':bad['fingerprint']['abort_start_slots'][key]=2600015
   elif name=='missing_slots':bad['fingerprint'].pop('abort_start_slots')
   elif name=='unsupported_decoder':bad['fingerprint']['abort_metadata_protocol']=0
   elif name=='changed_page':bad['fingerprint']['forks'][0]['abort_metadata_sha256']='0'*64
   elif name=='missing_digest':bad['fingerprint']['forks'][0].pop('abort_metadata_sha256')
   else:bad=copy.deepcopy(a);bad['fingerprint']['forks'][0]['sha256']='0'*64
   check(f'{g}-{name}',a,bad,False)
 try:sql(3,'SELECT partdist.emit_abort_metadata_repair(%s::oid,%s::jsonb)',(26300,'{"36865":2600014}'));raise AssertionError('unverified direct repair accepted')
 except psycopg2.Error as e:assert e.pgcode=='55000'
 starts={n:(root/f'node{n}/server.log').stat().st_size for n in (3,51)}
 faults_started=True;faults(0,1)
 # Automatic maintenance is now allowed to propose the correction. The
 # replay fault prevents it from certifying recovery or removing warnings.
 end=time.monotonic()+1200
 while True:
  status={f'{n}:{g}':records(n,g) for n in (3,51) for g in (102012,102013)}
  if all(v for v in status.values()) and all(log_contains(n,'test-only abort metadata write failure',starts[n]) for n in (3,51)):break
  for leader,g in ((3,102012),(51,102013)):
   try:sql(leader,'SELECT partdist.pg_raft_group_repair_abort_metadata(%s)',(g,))
   except psycopg2.Error as e:
    if e.pgcode not in ('55000','XX000','55P03','57014','08006'):raise
  for n,g in ((51,102012),(3,102013)):kick_follower(n,g)
  assert time.monotonic()<end,'committed repair/replay failure not observed';time.sleep(5)
 warnings_retained();r['records_fault1']=status
 assert slot(51,102012)==[0,0,0,3,0] and slot(3,102013)==[0,0,0,3,0]
 r['before_write_failure_verified']=True;save()
 faults(0,2);end=time.monotonic()+600
 while True:
  for n,g in ((51,102012),(3,102013)):kick_follower(n,g)
  if all(log_contains(n,'test-only error after durable abort metadata write',starts[n]) for n in (3,51)):break
  assert time.monotonic()<end;time.sleep(3)
 warnings_retained()
 assert slot(51,102012)==slot(3,102012)==[0,2600014,0,3,0]
 assert slot(3,102013)==slot(51,102013)==[0,2600014,0,3,0]
 r['after_durable_write_failure_verified']=True;save()
 faults(0,0);cleaned=True;end=time.monotonic()+1200
 while any((root/f'node{old["node"]}/pg_parwal/{old["oid"]}/diverged').exists() for old in r['original'].values()):
  for n,g in ((51,102012),(3,102013)):kick_follower(n,g)
  assert time.monotonic()<end,'ordinary full recovery proof did not complete';time.sleep(5)
 r['proofs']={}
 for key,old in r['original'].items():
  d=root/f'node{old["node"]}/pg_parwal/{old["oid"]}'
  archives=[p for p in d.glob('reconciled_*.warning') if hashlib.sha256(p.read_bytes()).hexdigest()==old['sha256']];assert len(archives)==1
  proof=json.loads(pathlib.Path(str(archives[0])+'.json').read_text())
  assert proof['mode']=='verified_clean_follower_v1' and proof['clean_followers']>=1
  assert all(peer['fingerprint']==proof['local']['fingerprint'] for peer in proof['peers'])
  r['proofs'][key]=proof
 for n in (3,51):
  for g in (102012,102013):
   key=f'{n}:{g}';after=prefix(n,g);before=r['prefix_before'][key]
   assert after['commit']>=before['commit'] and all(after['entries'][i]==v for i,v in before['entries'].items())
   assert records(n,g)==r['records_fault1'][key],('repair must resume its original record',key)
  assert sql(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")==[(0,0,0,'on')]
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if not cleaned:
  try:faults(0 if faults_started else 1,0);r['faults_cleared_after_failure']=faults_started;r['observation_fence_retained']=not faults_started;save()
  except BaseException as e:r['cleanup_error']=repr(e);save()
 for c in connections.values():c.close()
 for n in (3,51):
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-350000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
