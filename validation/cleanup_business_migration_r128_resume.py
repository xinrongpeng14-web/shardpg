"""Real source cleanup through the coordinator API, rollback at three product
fault points, exact retry and normal source restart. Only the marked fixture.
Simulated errors and process stops are not real power loss.
"""
import hashlib,json,os,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/switch-business-migration-r126-resume/result.json').read_text())['passed']
assert json.loads((root/'evidence/upgrade-recovery-r128-resume/result.json').read_text())['passed']
assert json.loads((root/'evidence/install-completion-r127/result.json').read_text())['passed']
assert json.loads((root/'evidence/install-cleanup-diagnostics-r127/result.json').read_text())['passed']
business=json.loads((root/'evidence/business-vacu-r116/result.json').read_text())
out=root/'evidence/cleanup-business-migration-r128-resume';out.mkdir(exist_ok=False)
prior=json.loads((root/'evidence/cleanup-business-migration-r128/result.json').read_text())
assert prior.get('error') and [f['point'] for f in prior['faults']]==[1]
assert prior['faults'][0]['source_after_rollback']==[True,True,False]
assert json.loads((root/'evidence/install-cleanup-resume-r128/result.json').read_text())['passed']
r={'scope':__doc__,'calls':[],'faults':prior['faults'],'retired_history':prior['retired_history'],'restarts':[]};key='move:4:0:49:51';ports={1:18732,3:18734,49:18749,51:18751};stopped=False;fault_enabled=False
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,default=str,indent=2));p.replace(out/'result.json')
def sql(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=600000 -c lock_timeout=2000 -c citus.override_table_visibility=false',application_name='r127-source-cleanup');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
def fault(n):
 global fault_enabled
 assert n in (0,1,2,3)
 sql(49,f'ALTER SYSTEM SET shardpg.test_replica_cleanup_fault = {n}')
 fault_enabled=n!=0;sql(49,'SELECT pg_reload_conf()')
 deadline=time.monotonic()+30
 while sql(49,"SELECT current_setting('shardpg.test_replica_cleanup_fault')")[0][0]!=str(n):
  assert time.monotonic()<deadline;time.sleep(1)
def cleanup(expect_fault=None):
 deadline=time.monotonic()+900
 while True:
  try:
   result=sql(1,'SELECT * FROM shardpg.cleanup_replica_move(%s)',(key,))
   if result[0][0]=='complete':
    assert expect_fault is None,'injected failure unexpectedly returned complete'
    return result
   assert result[0][0]=='source_draining',result
  except psycopg2.Error as e:
   if expect_fault and expect_fault in str(e):return {'expected_error':str(e)}
   if e.pgcode not in ('55000','55P03','57014','08006'):raise
  assert time.monotonic()<deadline,'cleanup remains pending; preserve original request and storage';time.sleep(5)
def source():
 return sql(49,"SELECT EXISTS(SELECT 1 FROM pg_class WHERE oid=%s),EXISTS(SELECT 1 FROM partdist.shard_identity WHERE global_shard_id=102013),EXISTS(SELECT 1 FROM partdist.replica_cleanup_receipt WHERE operation_key=%s AND group_id=102013)",(r['source_oid'],key))[0]
def history():
 return {p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in (root/'node49').glob('pg_raft*102013') if p.is_file()}
def ctl(action):
 global stopped
 cmd=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),'/work/pg-install/bin/pg_ctl','-D',str(root/'node49'),'-w','-t','60']
 cmd+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node49/server.log'),'start']
 p=subprocess.run(cmd,capture_output=True,text=True,timeout=75);(out/(action+'.log')).write_text(p.stdout+p.stderr);r['restarts'].append({'action':action,'code':p.returncode});save();assert p.returncode==0;stopped=action=='stop'
try:
 r['source_oid']=sql(49,'SELECT local_oid::bigint FROM partdist.shard_identity WHERE global_shard_id=102013')[0][0]
 r['other_source_identity']=sql(49,'SELECT to_jsonb(i) FROM partdist.shard_identity i WHERE global_shard_id=102012')
 r['target_identity']=sql(51,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')
 assert source()==(True,True,False)
 expected={1:'test-only failure after retired replay fence',2:'test-only failure after retired relation drop',3:'test-only failure after cleanup receipt'}
 assert history()==r['retired_history']
 assert not sql(49,'SELECT partdist.pg_raft_group_lifetime_status(102013)')[0][0]['present']
 try:
  sql(49,'SELECT partdist.replay_enable(%s::regclass)',(r['source_oid'],))
  raise AssertionError('retired source replay was re-enabled')
 except psycopg2.Error as e:
  assert e.pgcode=='55000' and 'retired relation' in str(e)
 assert source()==(True,True,False)
 for point in (2,3):
  fault(point);observed=cleanup(expected[point]);fault(0)
  r['faults'].append({'point':point,'observed':observed,'source_after_rollback':source()});save()
  assert source()==(True,True,False),'failed PG cleanup must preserve relation/catalog and omit receipt'
  assert sql(49,'SELECT partdist.pg_raft_local_incarnation_status(102013)')[0][0]['state']=='retired'
  assert (root/f"node49/pg_parwal/{r['source_oid']}/retired_storage").is_file()
  if point==1:
   r['retired_history']=history()
   try:
    sql(49,'SELECT id FROM public.r29_witness_probe_102013 LIMIT 1')
    raise AssertionError('retired source still served business reads')
   except psycopg2.Error as e:
    assert e.pgcode=='55000','retired source must be fenced explicitly'
  else:assert history()==r['retired_history']
 # Exercise the installed product CLI for the successful cleanup and record
 # every result. A disconnect is retried with the same original operation.
 r['cli_attempts']=[];deadline=time.monotonic()+900
 while True:
  command=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py','--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres','--psql','/work/pg-install/bin/psql','--timeout','600','cleanup-replica','--operation-key',key]
  r['inflight_command']=command;save()
  at=time.time();p=subprocess.run(command,env=dict(os.environ,PGPASSFILE=str(root/'pgpass')),capture_output=True,text=True,timeout=660)
  label='cli-cleanup-'+str(len(r['cli_attempts'])+1);(out/(label+'.log')).write_text(p.stdout+p.stderr)
  r['cli_attempts'].append({'command':command,'code':p.returncode,'seconds':time.time()-at,'log':label+'.log'});save()
  if p.returncode==0:
   result=json.loads(p.stdout.splitlines()[0]);assert result['stage']=='complete' and result['detail']['operation_key']==key;break
  assert time.monotonic()<deadline,'original cleanup remains pending; preserve receipts/history';time.sleep(5)
 r['cleaned']=cleanup();assert source()==(False,False,True)
 r['receipt']=sql(49,'SELECT to_jsonb(r) FROM partdist.replica_cleanup_receipt r WHERE group_id=102013')
 assert history()==r['retired_history']
 r['retry']=cleanup();assert source()==(False,False,True)
 assert sql(49,'SELECT to_jsonb(r) FROM partdist.replica_cleanup_receipt r WHERE group_id=102013')==r['receipt']
 assert sql(49,'SELECT count(*) FROM partdist.replay_status() WHERE shard=%s::oid',(r['source_oid'],))[0][0]==0
 assert sql(49,'SELECT count(*) FROM partdist.raft_group WHERE group_id=102013')[0][0]==0
 ctl('stop')
 r['completed_with_source_offline']=[]
 for action in ('prepare-replica','switch-replica','cleanup-replica'):
  command=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py','--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres','--psql','/work/pg-install/bin/psql','--timeout','120',action]
  command+=['--shard','102013','--from-host','127.0.0.1','--from-port','18749','--to-host','127.0.0.1','--to-port','18751'] if action=='prepare-replica' else ['--operation-key',key]
  r['inflight_command']=command;save()
  p=subprocess.run(command,env=dict(os.environ,PGPASSFILE=str(root/'pgpass')),capture_output=True,text=True,timeout=140)
  (out/(action+'-source-offline.log')).write_text(p.stdout+p.stderr)
  item={'command':command,'code':p.returncode};r['completed_with_source_offline'].append(item);save();assert p.returncode==0
  item['result']=json.loads(p.stdout.splitlines()[0]);save()
  assert item['result']['stage']=='complete' and item['result']['detail']['historical_completion']
  assert item['result']['detail']['source_probe_required'] is False and item['result']['detail']['current_target_health_checked'] is False
 ctl('start')
 r['retry_after_restart']=cleanup();assert source()==(False,False,True)
 assert history()==r['retired_history']
 assert not sql(49,'SELECT partdist.pg_raft_group_lifetime_status(102013)')[0][0]['present']
 assert sql(49,'SELECT to_jsonb(i) FROM partdist.shard_identity i WHERE global_shard_id=102012')==r['other_source_identity']
 assert sql(51,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')==r['target_identity']
 r['business']=sql(51,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_102013 WHERE id=%s',(business['chosen']['102013'],))
 assert r['business']==[(business['chosen']['102013'],256,business['payload_checksums']['102013'])]
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
finally:
 if stopped:ctl('start')
 if fault_enabled:fault(0)
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
