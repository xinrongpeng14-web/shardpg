"""Real legacy-warning proof: reject mismatched physical observations, then
archive only after comparison with an authenticated, fully replayed clean voter.
Faults affect only this disposable build. No marker, page, metadata or Raft peer
is edited by the fixture. Automatic recovery performs the eventual archival.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r152/result.json').read_text())['passed']
before=json.loads((root/'evidence/quiesce-r150/result.json').read_text())
out=root/'evidence/peer-warning-recovery-r152-r2';out.mkdir(exist_ok=False)
prior=json.loads((root/'evidence/peer-warning-recovery-r152/result.json').read_text());assert prior.get('error') and prior['faults_cleared']
r={'scope':__doc__,'calls':[],'original':{},'proofs':{},'negative':prior['negative'],'fixture_retry_of':'peer-warning-recovery-r152'};read_connections={}
ports={1:18732,2:18733,3:18734,51:18751}
block="\n# r152 isolated observation fault\nshardpg.test_replica_observation_fault = '1'\n"
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def connect(n):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',
  passfile=str(root/'pgpass'),connect_timeout=30,options='-c statement_timeout=300000 -c lock_timeout=2000',
  application_name='r152-physical-proof');c.autocommit=True;return c
def execute(c,n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:x['seconds']=time.time()-x['at'];save()
def sql(n,s,args=()):
 # Reuse only the read-only inspection connection. Explicit SET/fault calls
 # below retain separate short-lived sessions and cannot leak into this pool.
 c=read_connections.get(n)
 if c is None or c.closed:c=connect(n);read_connections[n]=c
 try:return execute(c,n,s,args)
 except psycopg2.Error:
  c.close();read_connections.pop(n,None);raise
def ready(n,s,args=()):
 end=time.monotonic()+900
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in (None,'55P03','55000','57014','08006') or time.monotonic()>end:raise
   time.sleep(5)
def clear_faults():
 for n in (3,51):
  p=root/f'node{n}/postgresql.auto.conf';s=p.read_text()
  if block in s:
   assert s.count(block)==1
   p.write_text(s.replace(block,''))
  sql(n,'SELECT pg_reload_conf()')
  end=time.monotonic()+45
  while sql(n,"SELECT current_setting('shardpg.test_replica_observation_fault')")!=[('0',)]:
   assert time.monotonic()<end,'observation fault reload remains unconfirmed'
   time.sleep(1)
 r['faults_cleared']=True;save()
try:
 for n in (3,51):
  p=root/f'node{n}/postgresql.auto.conf'
  assert block not in p.read_text()
  with p.open('a') as f:f.write(block)
  sql(n,'SELECT pg_reload_conf()')
 for n in (3,51):
  for g,oid,warning in before['inventory'][str(n)]['warnings']:
   if warning is not None and g in (102012,102013):
    p=root/f'node{n}/pg_parwal/{oid}/diverged'
    assert p.read_text().strip()==warning.strip()
    r['original'][f'{n}:{g}']={'node':n,'group':g,'oid':oid,'warning':warning,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
 assert len(r['original'])==2;save()
 for key,old in r['original'].items():
  n=old['node'];g=old['group'];other=51 if n==3 else 3
  m=ready(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0]
  if m['role']!='leader':
   source=m['leader_node'];assert source==other
   assert ready(source,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]['state']=='voting_replicas_verified'
   sql(source,'SELECT partdist.pg_raft_group_transfer_leader(%s,%s,90000)',(g,n))
  end=time.monotonic()+900
  while True:
   ms={node:ready(node,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for node in (n,other)}
   if ms[n]['role']=='leader' and ms[other]['role']=='follower' and all(m['leader_node']==n and m['last_applied']==m['journal_commit_index']==m['last_log_index'] for m in ms.values()) and len({m['current_term'] for m in ms.values()})==1:break
   assert time.monotonic()<end,'leader/follower did not converge';time.sleep(5)
  # Actual product physical proof fails before archival on local evidence
  # mismatch. Also check a peer error while local observation itself succeeds.
  for stage in (1,2,3,0):
   if any(x['group']==g and x['local_fault']==stage for x in r['negative']):continue
   c=connect(n)
   try:
    execute(c,n,'SET shardpg.test_replica_observation_fault=%s',(str(stage),))
    deadline=time.monotonic()+600
    while True:
     try:
      execute(c,n,'SELECT partdist.pg_raft_group_reconcile_handover_warning_from_peer(%s)',(g,))
      raise AssertionError('faulty physical evidence was accepted')
     except psycopg2.Error as e:
      p=root/f'node{n}/pg_parwal/{old["oid"]}/diverged'
      assert hashlib.sha256(p.read_bytes()).hexdigest()==old['sha256']
      if 'test-only replica observation mismatch' in str(e):
       assert e.pgcode==('XX001' if stage else '55000'),str(e)
       r['negative'].append({'group':g,'node':n,'local_fault':stage,'peer_fault':1,'code':e.pgcode,'original_warning_retained':True});save();break
      if e.pgcode not in ('55P03','55000','57014','08006') or time.monotonic()>deadline:raise
      r.setdefault('transient_checks',[]).append({'group':g,'stage':stage,'code':e.pgcode,'message':str(e)});save();time.sleep(3)
   finally:c.close()
 clear_faults()
 end=time.monotonic()+1200
 while True:
  remaining=[]
  for key,old in r['original'].items():
   directory=root/f'node{old["node"]}/pg_parwal/{old["oid"]}'
   if (directory/'diverged').exists():remaining.append(key);continue
   archives=[p for p in directory.glob('reconciled_*.warning') if p.read_text().strip()==old['warning'].strip()]
   assert len(archives)==1,(key,'original archive absent or ambiguous')
   archive=archives[0];proof_path=pathlib.Path(str(archive)+'.json');proof=json.loads(proof_path.read_text())
   assert proof['mode']=='verified_clean_follower_v1' and proof['clean_followers']>=1
   local=proof['local'];assert len(proof['peers'])==1
   for obs in [local]+proof['peers']:
    rec=obs['recovery'];assert rec['local_recovery_verified'] and rec['baseline_incarnation_verified'] and rec['rdl_config_verified']
    assert rec['committed_voters']==[3,51]
    assert obs['fingerprint']==local['fingerprint'] and obs['schema']==local['schema']
    assert obs['log_images'] is None
   peer=proof['peers'][0];assert peer['warning'] is None and peer['recovery']['role']=='follower'
   assert peer['checkpoint']==peer['recovery']['physical_plsn']
   r['proofs'][key]={'archive':str(archive),'proof_sha256':hashlib.sha256(proof_path.read_bytes()).hexdigest()}
   (out/(key.replace(':','-')+'-proof.json')).write_text(json.dumps(proof,indent=2))
   (out/(key.replace(':','-')+'-warning.log')).write_bytes(archive.read_bytes())
  r['remaining']=remaining;save()
  if not remaining:break
  assert time.monotonic()<end,'background peer proof did not complete; original evidence preserved';time.sleep(5)
 for g in (102012,102013):
  n=ready(1,'SELECT partdist.group_leader_now(%s,ARRAY[3,51])',(g,))[0][0]
  r.setdefault('physical',{})[g]=ready(n,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
  assert r['physical'][g]['state']=='voting_replicas_verified'
 for n in ports:
  assert sql(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")==[(0,0,0,'on')]
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if not r.get('faults_cleared'):
  try:clear_faults()
  except BaseException as e:r['cleanup_error']=repr(e);save()
 for c in read_connections.values():c.close()
 for n in (3,51):
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-300000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
