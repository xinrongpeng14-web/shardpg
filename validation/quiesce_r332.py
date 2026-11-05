"""Normal stop of only five dedicated fixture members for verified replay resume and original physical terminal recovery; preserve all warning files and original pending transactions. Preserve all transaction histories and data; never manually complete prepared transactions."""
import json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
previous=json.loads((root/'evidence/native-delivery-fault-r143/result.json').read_text());assert previous.get('error') and previous['client_commit_returned'] and previous['prepared_crash_recovery_preserved']
assert json.loads((root/'evidence/upgrade-recovery-r186/result.json').read_text())['passed']
assert json.loads((root/'evidence/upgrade-recovery-r217/result.json').read_text())['installed']
deadline=time.monotonic()+1800
while True:
 prior=json.loads((root/'evidence/continue-closure-r330/result.json').read_text())
 if prior.get('error') or prior.get('passed'):break
 assert time.monotonic()<deadline,'prior acceptance is still running';time.sleep(5)
assert prior.get('error'),'acceptance succeeded; reassess rather than stopping its successors'

assert json.loads((root/'evidence/upgrade-recovery-r307/result.json').read_text())['passed']
assert json.loads((root/'evidence/postbaseline-images-r261/result.json').read_text()).get('error')
assert json.loads((root/'evidence/reprovision-lock-r262/result.json').read_text())['passed']
assert json.loads((root/'evidence/build-r331/result.json').read_text())['passed']
out=root/'evidence/quiesce-r332';out.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,47:18747,51:18751}
r={'scope':__doc__,'steps':[],'inventory':{}}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
try:
 for n,port in ports.items():
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',
   passfile=str(root/'pgpass'),connect_timeout=30,
   options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r332-quiesce');c.autocommit=True
  try:
   with c.cursor() as q:
    deadline=time.monotonic()+480
    while True:
     q.execute("SELECT pid,application_name,left(query,180) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active' AND (application_name IN ('r137-recovery','shardpgctl','r129-switch-migration','r129-source-cleanup','r129-real-vacu','r130-real-node-removal','r130-membership-restart','r135-real-node-removal','r136-cli-lifecycle','r138-cli-lifecycle','r139-cli-lifecycle','r140-cli-lifecycle','r140-cache-projection','r140-real-vacu','r142-real-vacu','r143-native-delivery','r145-real-vacu','r146-dispatch-recovery','r146-own-profile','r147-real-vacu','r149-real-replica-preparation','r150-local-warning-gap','r151-real-vacu','r151-recovery','r150-recovery-observer','r152-peer-warning','r153-physical-diagnosis','r155-observer-lock','r157-abort-metadata','r158-predicate-check','r181-native-resume','r180-recovery','r186-recovery','r187-native-resume','r191-recovery','r195-recovery','r200-recovery','r204-readonly-verifier','r205-recovery','r210-recovery','r213-public-dispatch','r215-dispatch-observer','r208-public-recovery','r209-native-proof','r197-readonly-diagnosis','r199-waits','r192-outcome-diagnose','r193-outcome-observer','r185-own-profile','r177-recovery','r178-branch-diagnosis','r178-follower-observer','r180-native-identity-observer','r218-native-resume','r224-prepare-observer','r238-control-diagnosis','r230-native-resume','r244-native-resume','r241-recovery','r243-real-poll','r243-poll-observer','r254-native-resume','r248-recovery','r256-control-diagnosis','r259-recovery','r261-image-proof','r262-lock-observer','r262-lock-holder','r265-marker-layout','r268-recovery','r270-original-image-recovery','r275-recovery','r277-original-image-recovery','r286-recovery','r287-original-image-recovery','r293-readonly-image-diagnostic','r294-readonly-image-diagnostic','r297-recovery','r298-original-image-recovery','r304-readonly-diagnosis','r311-native-resume','r329-native-resume','r328-readonly') OR query LIKE 'SELECT * FROM shardpg.add_node(%%' OR query LIKE 'SELECT shardpg.set_node_name(%%' OR query LIKE 'SELECT * FROM shardpg.switch_replica_move(%%' OR query LIKE 'SELECT * FROM shardpg.cleanup_replica_move(%%' OR query LIKE 'SELECT partdist.cleanup_retired_replica(%%' OR query LIKE 'SELECT partdist.pg_raft_group_verify_replicas(%%' OR query LIKE 'SELECT partdist.pg_raft_group_transfer_leader(%%')")
     active=q.fetchall()
     if not active:break
     r.setdefault('inflight_wait',[]).append({'node':n,'active':active,'at':time.time()});save()
     assert time.monotonic()<deadline,'management statement still in flight; preserve old runtime'
     time.sleep(5)
    q.execute("SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")
    pending=q.fetchone();assert pending[3]=='on',(n,pending)
    q.execute('SELECT dtxid,coord_gsid,phase FROM partdist.dtx_coord_tx ORDER BY dtxid');registrations=q.fetchall()
    assert all(x[0]>=118785 and x[1] in (102012,102013) for x in registrations),(n,registrations)
    q.execute('SELECT to_jsonb(p) FROM pg_prepared_xacts p');r.setdefault('prepared',{})[n]=q.fetchall()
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
     q.execute('SELECT group_id FROM partdist.pg_raft_group_status() ORDER BY group_id');ids=[x[0] for x in q.fetchall() if x[0] in (0,102012,102013)]
    if node['state']!='active':
     assert (n==47 and node['state']=='not_admitted') or (n in (49,57) and node['state']=='retired');ids=[]
    before={}
    for g in ids:
     q.execute('SELECT partdist.pg_raft_membership_status(%s)',(g,));before[g]=q.fetchone()[0]
     assert before[g]['phase']=='stable', (n,g,before[g])
    q.execute('SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id');identity=q.fetchall()
    q.execute("SELECT current_setting('pg_raft.test_learner_admission_fault'),current_setting('shardpg.test_replica_cleanup_fault'),current_setting('shardpg.test_replica_observation_fault'),current_setting('shardpg.test_dtx_delivery_fault')")
    assert q.fetchone()==('0','0','0','0')
    q.execute('SELECT global_shard_id,local_oid,partdist.shard_divergence(local_oid) FROM partdist.shard_identity ORDER BY global_shard_id');warnings=q.fetchall()
    r['inventory'][n]={'memberships':before,'identity':identity,'node':node,'pending':pending,'warnings':warnings};save()
  finally:c.close()
 for n in (47,51,3,2,1):
  command=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),
   pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60','-m','fast','stop']
  p=subprocess.run(command,capture_output=True,text=True,timeout=75)
  (out/f'stop-{n}.log').write_text(p.stdout+p.stderr)
  r['steps'].append({'command':command,'code':p.returncode});save();assert p.returncode==0
  print('stopped',n,flush=True)
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
