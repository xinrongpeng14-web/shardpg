"""Preserve the r349 mixed read/rollback outcomes and explicitly record the 120-second PREPARE test profile, then normally stop only the five dedicated nodes for matching runtime installation. No transaction or warning is manually erased."""
import json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/continue-closure-r351/result.json').read_text()).get('error')
assert json.loads((root/'evidence/build-r357/result.json').read_text())['passed']
assert json.loads((root/'evidence/business-outcome-r355/result.json').read_text())['complete']
out=root/'evidence/quiesce-r358';out.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,47:18747,51:18751};r={'scope':__doc__,'inventory':{},'calls':[],'steps':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def query(c,n,s,args=()):
 end=time.monotonic()+600
 while True:
  x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
  try:
   with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall();return x['rows']
  except psycopg2.Error as e:
   x['error']={'code':e.pgcode,'message':e.diag.message_primary}
   if e.pgcode not in ('55P03','55000','57014') or time.monotonic()>end:raise
   time.sleep(3)
  finally:x['seconds']=time.time()-x['at'];save()
try:
 for n,port in ports.items():
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=30,options='-c statement_timeout=120000 -c lock_timeout=2000',application_name='r358-quiesce');c.autocommit=True
  try:
   active=query(c,n,"SELECT pid,application_name FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active' AND (application_name LIKE 'r349-%' OR application_name LIKE 'r343-%' OR application_name LIKE 'r154-%' OR application_name='shardpgctl')")
   assert not active,'business/management validation remains active'
   inv=r['inventory'][n]={};save()
   inv['node']=query(c,n,'SELECT partdist.pg_raft_node_identity_status()')[0][0];assert inv['node']['state']=='active' and inv['node']['node_id']==n
   inv['identity']=query(c,n,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')
   inv['pending']=query(c,n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")[0];assert inv['pending']==(0,0,0,'on')
   inv['registrations']=query(c,n,'SELECT dtxid,coord_gsid,phase FROM partdist.dtx_coord_tx ORDER BY dtxid')
   inv['prepared']=query(c,n,'SELECT gid,transaction::text,prepared FROM pg_prepared_xacts ORDER BY gid')
   inv['warnings']=query(c,n,'SELECT global_shard_id,local_oid,partdist.shard_divergence(local_oid) FROM partdist.shard_identity ORDER BY global_shard_id')
   groups=(0,102012,102013) if n in (3,47,51) else (0,)
   inv['memberships']={g:query(c,n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for g in groups}
   assert all(m['phase']=='stable' for m in inv['memberships'].values())
   assert inv['memberships'][0]['committed_voters']==[1,2,3,47,51]
   if n in (3,47,51):
    assert all(inv['memberships'][g]['committed_voters']==[3,47,51] for g in (102012,102013))
    inv['original_verdicts']={}
    for g,x,expected in ((102012,147459,(1,4200008)),(102013,151553,(1,4300002)),(102012,151554,(2,0)),(102012,151555,(2,0))):
     value=query(c,n,'SELECT * FROM partdist.dtx_peek(%s,%s)',(g,x));assert value==[expected];inv['original_verdicts'][x]=value
   assert query(c,n,"SELECT current_setting('pg_raft.test_learner_admission_fault'),current_setting('shardpg.test_replica_cleanup_fault'),current_setting('shardpg.test_replica_observation_fault'),current_setting('shardpg.test_dtx_delivery_fault')")==[('0','0','0','0')];save()
   inv['timeout_profile_before']=query(c,n,"SELECT current_setting('shardpg.prepare_timeout_ms'),current_setting('shardpg.coordinate_timeout_ms')")[0]
   with c.cursor() as q:q.execute("ALTER SYSTEM SET shardpg.prepare_timeout_ms='120000'")
   inv['timeout_profile_on_next_start']={'prepare_timeout_ms':120000,'scope':'dedicated fixture only; prior 30000ms failures retained','coordinate_timeout_ms':'unchanged; normal parent budget formula applies'};save()
  finally:c.close()
 for n in (47,51,3,2,1):
  command=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60','-m','fast','stop']
  p=subprocess.run(command,capture_output=True,text=True,timeout=90);(out/f'stop-{n}.log').write_text(p.stdout+p.stderr)
  r['steps'].append({'command':command,'code':p.returncode});save();assert p.returncode==0
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
