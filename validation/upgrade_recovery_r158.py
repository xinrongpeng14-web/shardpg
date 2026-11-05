"""Install verified legacy-warning recovery and immutable-origin migration retry into stopped dedicated nodes.
Validate original committed descriptors, node/replica identities and stable
configurations after normal startup. No membership or SQL metadata edits.
"""
import hashlib,json,pathlib,socket,struct,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
before=json.loads((root/'evidence/quiesce-r158/result.json').read_text());assert before['passed']
assert json.loads((root/'evidence/build-r158/result.json').read_text())['passed']
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
assert all(not (root/f'node{n}/postmaster.pid').exists() for n in ports)
out=root/'evidence/upgrade-recovery-r158';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[],'calls':[],'source_hashes':{},'test_fault_nodes':[]}
connections={}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=connections.get(n)
  if c is None or c.closed:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',
   passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=30,
   options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r158-recovery');c.autocommit=True;connections[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:
  item['seconds']=time.time()-item['at'];save()
def run(command,label):
 p=subprocess.run(command,capture_output=True,text=True,timeout=180)
 (out/(label+'.log')).write_text(p.stdout+p.stderr)
 r['steps'].append({'command':command,'label':label,'code':p.returncode});save();assert p.returncode==0,label
def entries(path):
 b=path.read_bytes();es={};commit=0
 group=int(path.name.rsplit('.',1)[1]);version=struct.unpack_from('<I',b,8)[0]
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
  source=pathlib.Path('/source')/project;dest=pathlib.Path('/work')/(project+'-r158-repair-policy')
  for p in source.rglob('*'):
   if not p.is_file() or not (p.suffix in ('.c','.h','.sql') or p.name=='Makefile'):continue
   rel=p.relative_to(source);data=p.read_bytes();assert data==(dest/rel).read_bytes(),str(rel)
   r['source_hashes'][project+'/'+str(rel)]=hashlib.sha256(data).hexdigest()
  run(['make','-C',str(dest),'install','PG_CONFIG='+pg+'/pg_config'],'install-'+project)
 # Carry forward the known observation-only fault in these dedicated nodes.
 for n in (3,51):
  config=root/f'node{n}/postgresql.auto.conf'
  old="\n# r157 isolated observation fault\nshardpg.test_replica_observation_fault = '1'\n"
  block="\n# r158 isolated observation fault\nshardpg.test_replica_observation_fault = '1'\n"
  data=config.read_text();assert data.count(old)==1 and block not in data
  config.write_text(data.replace(old,block));r['test_fault_nodes'].append(n);save()
 for n in (1,3,2,51,57,47,49):
  run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/('node47.pgpass' if n==47 else 'pgpass')),
   pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60','-l',str(root/f'node{n}/server.log'),'start'],'start-'+str(n))
  print('started',n,flush=True)
 previous=json.loads((root/'evidence/upgrade-recovery-r157/result.json').read_text());assert previous['passed']
 for name in ('pg-partdist-src/sql/replica_log_image.sql','pg-raft-src/sql/handover_reconciliation.sql'):
  assert r['source_hashes'][name]==previous['source_hashes'][name]
 r['sql_definitions_unchanged_from']='upgrade-recovery-r157';save()
 fields=('generation','config_index','config_term','phase','committed_voters','learners',
  'effective_old_voters','effective_new_voters','configuration_snapshot_index','configuration_snapshot_term')
 deadline=time.monotonic()+1800
 while True:
  ready=True;observed={}
  try:
   for node,inv in before['inventory'].items():
    n=int(node)
    for group,m in inv['memberships'].items():
     g=int(group);actual=sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0]
     observed[f'{n}:{g}']=actual
     if actual is None:
      ready=False;continue
     assert all(actual[k]==m[k] for k in fields),(n,g,actual,m)
     ready=ready and actual['last_applied']==actual['journal_commit_index']==actual['last_log_index'] and actual['current_term']>=m['current_term']
     ready=ready and actual['role'] in ('leader','follower')
   ready=ready and sum(m['role']=='leader' for key,m in observed.items() if key.endswith(':0'))==1
   for g in (102012,102013):
    ready=ready and sum(observed[f'{n}:{g}']['role']=='leader' for n in (3,51))==1
  except psycopg2.Error as e:
   if e.pgcode not in (None,'55000','55P03','57014','08006','08001'):raise
   ready=False
  r['memberships_after']=observed;save()
  if ready:break
  assert time.monotonic()<deadline,'original configurations not recovered; preserve all history';time.sleep(5)
 deadline=time.monotonic()+900
 while True:
  pending={n:sql(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)")[0] for n in (1,2,3,51)}
  r['retained_transaction_cleanup']=pending;save()
  if all(x==(0,0,0) for x in pending.values()):break
  assert time.monotonic()<deadline,'retained transaction registrations did not recover';time.sleep(5)
 for n in (3,51):
  assert sql(n,'SELECT * FROM partdist.dtx_peek(102012,94209)')==[(2,0)]
  assert sql(n,'SELECT * FROM partdist.dtx_peek(102012,94210)')==[(2,0)]
  assert sql(n,'SELECT * FROM partdist.dtx_peek(102013,98305)')==[(2,0)]
 for node,inv in before['inventory'].items():
  n=int(node)
  rows=sql(n,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')
  assert json.loads(json.dumps(rows,default=str))==inv['identity']
  if n in (49,57):
   identity=sql(n,'SELECT partdist.pg_raft_node_retirement_status()')[0][0]
   assert identity==inv['node']
  else:
   identity=sql(n,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
   for key in ('node_id','system_identifier','incarnation','cluster_uuid','state','genesis'):assert identity[key]==inv['node'][key]
  assert sql(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator'),current_setting('pg_raft.test_transfer_drop_campaign_reply'),current_setting('shardpg.test_dtx_delivery_fault')")==[(0,0,0,'on','off','0')]
 for name,old in r['prefix_before'].items():
  after=entries(root/name)
  assert after['commit']>=old['commit'] and all(after['entries'][k]==v for k,v in old['entries'].items()),name
 r['committed_prefix_preserved']=True;r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  p=root/f'node{n}/server.log'
  if p.exists():
   with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
for c in connections.values():c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
