"""Normal stop after original UNKNOWN business and read transactions have ended.
Native prepared/shared pending must be empty. Only their exact retained SQL
coordinator registrations may remain and must recover after normal startup.
Preserve every descriptor, identity and replica; never stop a management call
or a business transaction to install new binaries underneath it.
"""
import json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-delivery-r140/result.json').read_text())['passed']
assert json.loads((root/'evidence/delivery-projection-r140-r2/result.json').read_text())['passed']
prior=json.loads((root/'evidence/observe-business-r147-r150/result.json').read_text())
assert prior['observation_complete']
assert json.loads((root/'evidence/upgrade-recovery-r150/result.json').read_text())['passed']
assert all(prior['nodes'][n]['groups']['102013']['canonical']==[[2,0]] for n in ('3','51'))
assert json.loads((root/'evidence/peer-warning-recovery-r152-r2/result.json').read_text()).get('error')
assert json.loads((root/'evidence/continue-r152-r2/result.json').read_text()).get('error')
assert json.loads((root/'evidence/abort-metadata-recovery-r156-r2/result.json').read_text())['observation_fence_retained']
recovered=json.loads((root/'evidence/upgrade-recovery-r156/result.json').read_text());assert recovered['passed']
lock_test=json.loads((root/'evidence/observation-lock-r155-r2/result.json').read_text())
assert lock_test['checks'][0]['code']=='55P03' and lock_test.get('error')  # second target was a guarded follower, fixture failure retained
out=root/'evidence/quiesce-r157';out.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
r={'scope':__doc__,'steps':[],'inventory':{}}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
try:
 for n,port in ports.items():
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',
   passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=30,
   options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r157-quiesce');c.autocommit=True
  try:
   with c.cursor() as q:
    q.execute("SELECT pid,application_name,left(query,180) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active' AND (application_name IN ('r137-recovery','shardpgctl','r129-switch-migration','r129-source-cleanup','r129-real-vacu','r130-real-node-removal','r130-membership-restart','r135-real-node-removal','r136-cli-lifecycle','r138-cli-lifecycle','r139-cli-lifecycle','r140-cli-lifecycle','r140-cache-projection','r140-real-vacu','r142-real-vacu','r143-native-delivery','r145-real-vacu','r146-dispatch-recovery','r146-own-profile','r147-real-vacu','r149-real-replica-preparation','r150-local-warning-gap','r151-real-vacu','r151-recovery','r150-recovery-observer','r152-peer-warning','r153-physical-diagnosis','r155-observer-lock','r156-abort-metadata') OR query LIKE 'SELECT * FROM shardpg.switch_replica_move(%%' OR query LIKE 'SELECT * FROM shardpg.cleanup_replica_move(%%' OR query LIKE 'SELECT partdist.cleanup_retired_replica(%%' OR query LIKE 'SELECT partdist.pg_raft_group_verify_replicas(%%' OR query LIKE 'SELECT partdist.pg_raft_group_transfer_leader(%%')")
    assert not q.fetchall(),'management statement still in flight; do not replace its binary'
    q.execute("SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")
    pending=q.fetchone();assert pending[0:2]==(0,0) and pending[3]=='on',(n,pending)
    q.execute('SELECT dtxid,coord_gsid,phase FROM partdist.dtx_coord_tx ORDER BY dtxid');registrations=q.fetchall()
    assert not registrations,(n,registrations)
    r.setdefault('retained_registrations',{})[n]=registrations;save()
    if n in (49,57):
     q.execute('SELECT partdist.pg_raft_node_retirement_status()');node=q.fetchone()[0]
     assert node['state']=='retired'
    else:
     deadline=time.monotonic()+300
     while True:
      try:
       q.execute('SELECT partdist.pg_raft_node_identity_status()');node=q.fetchone()[0];break
      except psycopg2.Error as e:
       r.setdefault('identity_retries',[]).append({'node':n,'code':e.pgcode,'message':e.diag.message_primary,'at':time.time()});save()
       if e.pgcode not in ('55P03','55000') or time.monotonic()>deadline:raise
       time.sleep(3)
    ids=[]
    if n not in (49,57):
     q.execute('SELECT group_id FROM partdist.pg_raft_group_status() ORDER BY group_id');ids=[x[0] for x in q.fetchall()]
    if node['state']!='active':
     assert (n==47 and node['state']=='not_admitted') or (n in (49,57) and node['state']=='retired');ids=[]
    before={}
    for g in ids:
     q.execute('SELECT partdist.pg_raft_membership_status(%s)',(g,));before[g]=q.fetchone()[0]
     if before[g] is None:
      assert n in (3,51) and g==102013,(n,g,'unexpected unavailable group')
      q.execute('SELECT to_jsonb(s) FROM partdist.pg_raft_group_status() s WHERE group_id=%s',(g,));state=q.fetchone()[0]
      assert state['state']=='hardstate_error',state
      log=(root/f'node{n}/server.log').read_text(errors='replace')
      lines=log.splitlines();matches=[i for i,x in enumerate(lines) if f'durable journal for group {g} unavailable' in x and 'Resource temporarily unavailable' in x]
      assert matches,'missing concrete first-failure evidence'
      (out/f'first-flock-failure-{n}.log').write_text('\n'.join('\n'.join(lines[max(0,i-3):i+8]) for i in matches))
      r.setdefault('known_fenced_groups',{})[f'{n}:{g}']=state
      before[g]=recovered['memberships_after'][f'{n}:{g}']
     assert before[g]['phase']=='stable', (n,g,before[g])
    q.execute('SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id');identity=q.fetchall()
    q.execute("SELECT current_setting('pg_raft.test_learner_admission_fault'),current_setting('shardpg.test_replica_cleanup_fault'),current_setting('shardpg.test_replica_observation_fault'),current_setting('shardpg.test_dtx_delivery_fault')")
    assert q.fetchone()==(('0','0','1','0') if n in (3,51) else ('0','0','0','0'))
    q.execute('SELECT global_shard_id,local_oid,partdist.shard_divergence(local_oid) FROM partdist.shard_identity ORDER BY global_shard_id');warnings=q.fetchall()
    r['inventory'][n]={'memberships':before,'identity':identity,'node':node,'pending':pending,'warnings':warnings};save()
  finally:c.close()
 for n in ports:
  command=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/('node47.pgpass' if n==47 else 'pgpass')),
   pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60','-m','fast','stop']
  p=subprocess.run(command,capture_output=True,text=True,timeout=75)
  (out/f'stop-{n}.log').write_text(p.stdout+p.stderr)
  r['steps'].append({'command':command,'code':p.returncode});save();assert p.returncode==0
  print('stopped',n,flush=True)
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
