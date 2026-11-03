#!/usr/bin/env python3
"""Empty physical Citus placement recovery integration; not business/migration acceptance.

The only native-Citus exception creates a new empty schema with CHECK(false)
and its management operation in the same transaction. No user data is written,
no capability is changed, and no catalog is hand-populated.
"""
import hashlib,json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'data-bootstrap-r23';out.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734}
table='public.r23_recovery_probe'
report={'scope':'real empty physical Citus placements, independent nonvoting bootstrap and discovery; no business/migration acceptance','commands':[],'steps':[],'attempts':[]}
stopped=set()
def save():(out/'result.json').write_text(json.dumps(report,indent=2,default=str))
def conn(n):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=5);c.autocommit=True;return c
def query(c,s,args=()):
 report['commands'].append({'sql':s,'args':args});save()
 with c.cursor() as q:q.execute(s,args);return q.fetchall() if q.description else []
def sql(n,s,args=()):
 c=conn(n)
 try:
  with c.cursor() as q:q.execute('SET statement_timeout=45000')
  return query(c,s,args)
 finally:c.close()
def ctl(n,action):
 args=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','45']
 args+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start']
 p=subprocess.run(args,text=True,capture_output=True,timeout=50);label=f'{len(report["steps"]):02}-{action}-{n}'
 (out/(label+'.log')).write_text(p.stdout+p.stderr);report['steps'].append({'step':label,'code':p.returncode});save();assert p.returncode==0
 if action=='stop':stopped.add(n)
 else:stopped.discard(n)
def snapshot(n,gid):
 return {'identity':sql(n,'SELECT partdist.pg_raft_local_incarnation_status(%s)',(gid,))[0][0],
         'physical':sql(n,'SELECT si.local_oid,si.relfilenode,pg_relation_size(si.local_oid),partdist.partwal_verify_prefix_inventory(si.local_oid,0) FROM partdist.shard_identity si WHERE global_shard_id=%s',(gid,)),
         'group':sql(n,'SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=%s',(gid,)),
         'capability':sql(n,'SELECT partdist.pg_raft_group_membership_change_supported(%s)',(gid,))[0][0]}
try:
 report['initial']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),pg_catalog.citus_is_coordinator(),to_regprocedure('partdist.pg_raft_group_bootstrap_allocated(bigint)')::text")[0] for n in ports};save()
 assert all(v[0]=='on' and v[2] for v in report['initial'].values()) and report['initial'][1][1]
 assert sql(1,'SELECT to_regclass(%s)',(table,))[0][0] is None
 c=conn(1)
 try:
  query(c,'BEGIN');query(c,'SET LOCAL statement_timeout=45000')
  query(c,'CREATE TABLE public.r23_recovery_probe (id bigint PRIMARY KEY, payload text)')
  query(c,'SELECT partdist.shardpg_install_onboarding_fence(%s::regclass)',(table,))
  assert query(c,'SELECT count(*) FROM public.r23_recovery_probe')[0][0]==0
  query(c,"SET LOCAL shardpg.first_shard_coordinator=off")
  query(c,"SET LOCAL citus.shard_replication_factor=1")
  query(c,"SELECT pg_catalog.create_distributed_table(%s::regclass,'id',colocate_with=>'none',shard_count=>2)",(table,))
  report['operation_id']=query(c,'SELECT partdist.shardpg_onboarding_begin(%s::regclass,1)',(table,))[0][0];save()
  query(c,'COMMIT');report['schema_committed']=True;save()
  assert query(c,"SHOW shardpg.first_shard_coordinator")[0][0]=='on'
 except BaseException:query(c,'ROLLBACK');raise
 finally:c.close()
 end=time.monotonic()+240
 while True:
  result=sql(1,'SELECT partdist.shardpg_onboarding_resume(%s::uuid)',(report['operation_id'],))[0][0]
  report['attempts'].append(result);save()
  if result['state']=='awaiting_membership':break
  if time.monotonic()>end:raise RuntimeError(('bootstrap did not finish nonvoting stage',result))
  time.sleep(1)
 status=sql(1,'SELECT partdist.shardpg_onboarding_status(%s::uuid)',(report['operation_id'],))[0][0];report['status']=status;save()
 assert status['admission_ready'] is False and len(status['shards'])==2
 for sh in status['shards']:
  n,gid=sh['placement_node'],sh['shard_id'];assert n in (2,3) and sh['stage']=='placement_prepared'
  before=snapshot(n,gid);report.setdefault('replicas',[]).append({'node':n,'gid':gid,'before':before});case=report['replicas'][-1];save()
  retry=sql(n,'SELECT partdist.pg_raft_group_bootstrap_allocated(%s)',(gid,))[0][0];case['retry']=retry;save();assert retry['already_prepared'] is True
  ctl(n,'stop')
  paths=[p for p in (root/f'node{n}').iterdir() if p.is_file() and (p.name.endswith('.'+str(gid)) or p.name.startswith('pg_raft_local_incarnation'))]
  case['offline_files']={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in paths};save()
  ctl(n,'start');case['restored_slots']=sql(n,'SELECT partdist.pg_raft_restore_local_replicas()')[0][0];after=snapshot(n,gid);case['after']=after;save()
  assert case['restored_slots']>=1 and after['capability'] is False
  assert after['identity']==before['identity'] and after['physical']==before['physical']
  assert len(after['group'])==1 and after['group'][0][1:]==(0,0,0,0)
 report['passed']=True;save();print(json.dumps(report,default=str))
except BaseException as e:report['error']=repr(e);save();raise
finally:
 for n in sorted(stopped):ctl(n,'start')
