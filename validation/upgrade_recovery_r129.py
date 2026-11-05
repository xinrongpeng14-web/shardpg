"""Upgrade only the stopped marked fixture; preserve committed RDL prefixes, retired identity, learner configuration and actual committed business rows."""
import hashlib,json,pathlib,socket,struct,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
for name in ('quiesce-r129','build-r129-r2','retirement-live-r115','outcome-r116-before-r117'):assert json.loads((root/'evidence'/name/'result.json').read_text())['passed']
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
assert all(not (root/f'node{n}/postmaster.pid').exists() for n in ports)
out=root/'evidence/upgrade-recovery-r129';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[],'transient':[]};conns={}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=()):
 c=conns.get(n)
 if c is None or c.closed:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=10,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r129-recovery');c.autocommit=True;conns[n]=c
 with c.cursor() as q:
  q.execute(s,args) if args else q.execute(s)
  return q.fetchall() if q.description else None
def run(args,label):
 p=subprocess.run(args,capture_output=True,text=True,timeout=180);(out/(label+'.log')).write_text(p.stdout+p.stderr);r['steps'].append({'label':label,'code':p.returncode});save();assert p.returncode==0,label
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
pairs=[(2,102012),(3,102012),(49,102012),(51,102012),(3,102013),(49,102013),(51,102013)]
try:
 r['before_prefix']={f'{n}:{g}':entries(root/f'node{n}/pg_raft_durable_log.{g}') for n,g in pairs};save()
 for project in ('pg-raft-src','pg-partdist-src'):
  source=pathlib.Path('/source')/project;dest=pathlib.Path('/work')/(project+'-r129-recovery')
  r.setdefault('hashes',{})[project]={}
  for f in source.rglob('*'):
   if f.is_file() and (f.suffix in ('.c','.h','.sql') or f.name=='Makefile'):
    rel=f.relative_to(source);b=f.read_bytes();assert b==(dest/rel).read_bytes(),str(rel);r['hashes'][project][str(rel)]=hashlib.sha256(b).hexdigest()
  run(['make','-C',str(dest),'install','PG_CONFIG='+pg+'/pg_config'],'install-'+project)
 for n in (1,3,49,2,47,51,57):
  run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/('node47.pgpass' if n==47 else 'pgpass')),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60','-l',str(root/f'node{n}/server.log'),'start'],'start-'+str(n))
  print('started',n,flush=True)
 for n in ports:
  sql(n,pathlib.Path('/source/pg-raft-src/sql/data_learner_admission.sql').read_text())
  body=pathlib.Path('/source/pg-partdist-src/sql/learner_storage.sql').read_text()
  sql(n,'BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+body+'\nCOMMIT;')
  r.setdefault('sql_installed',[]).append(n);save()
 deadline=time.monotonic()+600;stable=0
 while True:
  good=False
  try:
   m={f'{n}:{g}':sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for n in (1,2,3,49,51,57) for g in [0]+({2:[102010],3:[102011,102012,102013],49:[102012],51:[102013]}.get(n,[]))}
   r['memberships']=m
   good=all(v and v['role'] in ('leader','follower') and v['last_log_index']==v['journal_commit_index']==v['last_applied'] for v in m.values())
   good=good and sum(m[f'{n}:0']['role']=='leader' for n in (1,2,3,49,51,57))==1
   for g in (102012,102013):
    nodes=(3,49) if g==102012 else (3,51)
    vs=[m[f'{n}:{g}'] for n in nodes]
    good=good and sum(v['role']=='leader' for v in vs)==1 and all(v['committed_voters']==([3,49] if g==102012 else [3,51]) and v['learners']==([51] if g==102012 else []) and v['phase']=='stable' for v in vs) and len({v['config_index'] for v in vs})==1
   r['retired_identity']=sql(2,'SELECT partdist.pg_raft_local_incarnation_status(102012)')[0][0]
   r['retired_lifetime']=sql(2,'SELECT partdist.pg_raft_group_lifetime_status(102012)')[0][0]
   assert r['retired_identity']==json.loads((root/'evidence/retirement-live-r115/result.json').read_text())['retired_identity']
   assert not r['retired_lifetime']['present']
   save()
  except psycopg2.Error as e:r['transient'].append({'code':e.pgcode,'message':str(e)[:1000]});save()
  if good:
   if not stable:stable=time.monotonic()
   if time.monotonic()-stable>=15:break
  else:stable=0
  assert time.monotonic()<deadline,'recovery did not converge; historical prefixes preserved';time.sleep(3)
 r['vacu']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT setting FROM pg_settings WHERE name='shardpg.coordinate_timeout_ms'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count()")[0] for n in ports}
 assert all(v==('on','180000',0,0) for v in r['vacu'].values())
 for n,g in pairs:
  after,ci=entries(root/f'node{n}/pg_raft_durable_log.{g}');before,cb=r['before_prefix'][f'{n}:{g}'];assert ci>=cb and all(after[k]==v for k,v in before.items() if k<=cb)
 r['target_staged']=sql(51,'SELECT partdist.pg_raft_local_incarnation_status(102012)')[0][0]
 assert r['target_staged']['state']=='staging'
 assert not sql(51,'SELECT partdist.pg_raft_group_lifetime_status(102012)')[0][0]['present']
 r['target_receipt']=sql(51,"SELECT partdist.pg_raft_group_learner_admission_status(102012,3,'3cc21a22-0526-497b-83e7-1a530e7d4ef3')")[0][0]
 assert r['target_receipt']['state']=='admission_recorded'
 assert sql(49,'SELECT partdist.pg_raft_local_incarnation_status(102013)')[0][0]['state']=='retired'
 assert not sql(49,'SELECT partdist.pg_raft_group_lifetime_status(102013)')[0][0]['present']
 r['committed_prefix_preserved']=True
 r['business_pending_warning_reconciliation']=True
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  f=root/f'node{n}/server.log'
  if f.exists():
   with f.open('rb') as h:h.seek(max(0,f.stat().st_size-160000));(out/f'failure-node{n}.log').write_bytes(h.read())
 raise
finally:
 for c in conns.values():c.close()
