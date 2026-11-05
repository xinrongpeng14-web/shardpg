"""Install heartbeat timing and single-open follower prefix proof into the normally stopped dedicated members. Preserve both committed write transactions and resolve each original timed-out read from durable evidence; never repeat business writes."""
import fcntl,hashlib,json,pathlib,socket,struct,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
before=json.loads((root/'evidence/quiesce-r346/result.json').read_text());assert before['passed']
assert json.loads((root/'evidence/build-r342/result.json').read_text())['passed']
ports={1:18732,2:18733,3:18734,47:18747,51:18751}
assert all(not (root/f'node{n}/postmaster.pid').exists() for n in (*ports,49,57))
out=root/'evidence/upgrade-recovery-r347';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[],'calls':[],'source_hashes':{}}
connections={}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  c=connections.get(n)
  if c is None or c.closed:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',
    passfile=str(root/'pgpass'),connect_timeout=30,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r347-recovery');c.autocommit=True;connections[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'context':e.diag.context};raise
 finally:x['seconds']=time.time()-x['at'];save()
def run(command,label):
 p=subprocess.run(command,capture_output=True,text=True,timeout=180)
 (out/(label+'.log')).write_text(p.stdout+p.stderr)
 r['steps'].append({'command':command,'label':label,'code':p.returncode});save();assert p.returncode==0,label

def entries(path):
 group=int(path.name.rsplit('.',1)[1]);directory=path.parent
 with (directory/f'.raft-group-{group:016x}.lock').open('rb') as lock:
  deadline=time.monotonic()+30
  while True:
   try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);break
   except BlockingIOError:
    assert time.monotonic()<deadline;time.sleep(.02)
  b=path.read_bytes()
 es={};commit=0;version=struct.unpack_from('<I',b,8)[0]
 assert version==(3 if group==0 else 4),str(path)
 o=52 if version==3 else 64
 assert b[:8]==(b'SRLOG003' if version==3 else b'SRLOG004')
 while o<len(b):
  magic,kind,seq,idx,term,n,flags,crc=struct.unpack_from('<IIQQQIII',b,o)
  assert magic==0x314c4452 and o+44+n<=len(b)
  data=b[o+44:o+44+n];o+=44+n
  if kind==1:es[idx]=(term,hashlib.sha256(data).hexdigest())
  elif kind==2:es={k:v for k,v in es.items() if k<=idx}
  elif kind==3:commit=idx
  elif kind==4:raise AssertionError('unexpected physical snapshot')
 return {'commit':commit,'entries':{k:v for k,v in es.items() if k<=commit}}
try:
 files=[p for n in ports for p in (root/f'node{n}').glob('pg_raft_durable_log.*') if p.name.rsplit('.',1)[1].isdigit()]
 r['prefix_before']={str(p.relative_to(root)):entries(p) for p in files};save()
 for project in ('pg-raft-src','pg-partdist-src'):
  source=pathlib.Path('/source')/project;dest=pathlib.Path('/work')/(project+'-r342-prefix-heartbeat')
  for p in source.rglob('*'):
   if not p.is_file() or not (p.suffix in ('.c','.h','.sql') or p.name=='Makefile'):continue
   rel=p.relative_to(source);data=p.read_bytes()
   assert data==(dest/rel).read_bytes(),str(rel)
   r['source_hashes'][project+'/'+str(rel)]=hashlib.sha256(data).hexdigest()
  run(['make','-C',str(dest),'install','PG_CONFIG='+pg+'/pg_config'],'install-'+project)
 modules=[] # C-only change; matching SQL is already installed
 for n in (1,2,51,47,3):
  run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60','-l',str(root/f'node{n}/server.log'),'start'],'start-'+str(n))
  for module in modules:
   definition=(pathlib.Path('/source')/module).read_text()
   definition='\n'.join(line for line in definition.splitlines() if line.strip() not in ('BEGIN;','COMMIT;','SET LOCAL citus.enable_ddl_propagation=off;'))
   sql(n,'BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+definition+'\nCOMMIT;')
  assert sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),current_setting('shardpg.test_dtx_delivery_fault')")==[('on','0')]
  print('started and installed',n,flush=True)
 r['installed']=True;save()
 fields=('generation','config_index','config_term','phase','committed_voters','learners','effective_old_voters','effective_new_voters','configuration_snapshot_index','configuration_snapshot_term')
 deadline=time.monotonic()+900
 while True:
  ready=True;observed={}
  try:
   for node,inv in before['inventory'].items():
    for group,m in inv['memberships'].items():
     n=int(node);g=int(group);actual=sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0];observed[f'{n}:{g}']=actual
     if actual is None:ready=False;continue
     assert all(actual[k]==m[k] for k in fields),(n,g,actual,m)
     ready=ready and actual['last_applied']==actual['journal_commit_index']==actual['last_log_index'] and actual['current_term']>=m['current_term'] and actual['role'] in ('leader','follower')
   ready=ready and sum(m['role']=='leader' for key,m in observed.items() if key.endswith(':0'))==1
   for g in (102012,102013):ready=ready and sum(observed[f'{n}:{g}']['role']=='leader' for n in (3,47,51))==1
  except psycopg2.Error as e:
   if e.pgcode not in (None,'55000','55P03','57014','08006','08001'):raise
   ready=False
  r['memberships_after']=observed;save()
  if ready:break
  assert time.monotonic()<deadline,'original memberships not recovered';time.sleep(5)
 for n,oid in ((3,26300),(51,18689),(47,27042)):
  r.setdefault('original_clog_before',{})[n]=sql(n,'SELECT partdist.shard_clog_recovery_identity(%s::oid,65536)',(oid,));save()
  assert sql(n,'SELECT * FROM partdist.dtx_peek(102012,114689)')==[(1,3400009)]
 deadline=time.monotonic()+900
 while True:
  states={n:sql(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)")[0] for n in ports}
  r['retained_transaction_cleanup']=states;save()
  if all(x==(0,0,0) for x in states.values()):break
  # Existing terminal registrations are retried by the normal dispatcher.
  # Native recovery is needed only when its own durable pending work remains.
  for n,state in states.items():
   if state[0] or state[1]:sql(n,'SELECT partdist.dtx_recover_prepared(0)')
   if state[2]:sql(n,'SELECT partdist.dtx_dispatch()')
  assert time.monotonic()<deadline,'original committed transaction remains pending after canonical recovery';time.sleep(5)
 # Identity inventory/endpoint algorithms unchanged; r259 and r262 evidence retained.
 # Recheck local identity and configuration across this actual restart.
 for node,inv in before['inventory'].items():
  n=int(node)
  assert json.loads(json.dumps(sql(n,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id'),default=str))==inv['identity']
  identity=sql(n,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
  for key in ('node_id','system_identifier','incarnation','cluster_uuid','state','genesis'):assert identity[key]==inv['node'][key]
 for name,old in r['prefix_before'].items():
  after=entries(root/name)
  assert after['commit']>=old['commit'] and all(after['entries'][k]==v for k,v in old['entries'].items()),name
 r['committed_prefix_preserved']=True;save()
 for n in (3,47,51):
  for xid in (143361,143362):assert sql(n,'SELECT * FROM partdist.dtx_peek(102012,%s)',(xid,))==[(2,0)]
 r['original_failed_reads_abort_verified']=[143361,143362];save()
 # The original write returned COMMIT. Later read requests may have committed
 # or aborted despite a lost reply; do not manufacture their verdicts.
 observed=set()
 for inv in before['inventory'].values():
  observed.update(int(row[0]) for row in inv['registrations'] if int(row[1])==102012)
  for row in inv['prepared']:
   if row[0].startswith('shardpg_fc_'):
    parts=row[0].split('_')
    if int(parts[3])==102012:observed.add(int(parts[2]))
 import re
 diagnostic=json.loads((root/'evidence/business-outcome-r345/result.json').read_text())
 for call in diagnostic['calls']:
  if 'FROM partdist.dtx_coord_tx' in call['sql']:
   observed.update(int(row[0]) for row in call.get('rows',[]) if int(row[1])==102012)
 for directory in ('business-outcome-r345','business-normal-r316'):
  for log in (root/'evidence'/directory).glob('*.log'):
   observed.update(int(x) for x in re.findall(r'shardpg_fc_(1474[0-9]+)_102012_',log.read_text(errors='replace')))
 observed={x for x in observed if 147459<x<=147469}
 observed.add(147469)
 r['original_read_verdicts']={}
 for xid in [147459]+sorted(observed):
  answers=[]
  for n in (3,47,51):
   deadline=time.monotonic()+600
   while True:
    try:
     verdict=sql(n,'SELECT * FROM partdist.dtx_peek(102012,%s)',(xid,))
     if len(verdict)==1 and (verdict[0][0]==1 and verdict[0][1]>0 or verdict[0]==(2,0)):break
    except psycopg2.Error as e:
     if e.pgcode not in ('55P03','55000','57014'):raise
    assert time.monotonic()<deadline,('original outcome unresolved',n,xid);time.sleep(5)
   answers.append(verdict[0])
  assert len(set(answers))==1,(xid,answers)
  if xid==147459:assert answers[0]==(1,4200008)
  else:r['original_read_verdicts'][xid]=answers[0]
  save()
 r['original_147459_commit_verified']=4200008;save()
 deadline=time.monotonic()+1200
 while True:
  statuses={n:sql(n,"SELECT group_id,state,current_term,partdist.pg_raft_group_service_ready(group_id) FROM partdist.pg_raft_group_status() WHERE group_id IN (102012,102013) ORDER BY group_id") for n in (3,47,51)}
  r['service_recovery']=statuses;save()
  if all(sum(x[3] and x[1]=='leader' for rows in statuses.values() for x in rows if x[0]==g)==1 for g in (102012,102013)):break
  assert time.monotonic()<deadline,'current-term primary physical recovery has not certified both groups';time.sleep(5)
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
finally:
 for c in connections.values():c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
