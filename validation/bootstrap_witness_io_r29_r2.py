#!/usr/bin/env python3
"""Actual RLI witness fsync failure during first placement bootstrap.
Runs only in the named disposable fixture. No real power-loss claim.
"""
import hashlib,json,os,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'bootstrap-witness-io-r29-r2';out.mkdir(exist_ok=False);os.chmod(out,0o777)
node=root/'node2';trigger=out/'fault.trigger';hit=out/'fault.hit';so=out/'fault.so'
r={'scope':'simulated fsync error in an actual nonvoting initial physical placement; no business migration/power-loss claim','commands':[],'steps':[],'attempts':[]};injected=False;stopped=False

def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=()):
 c=psycopg2.connect(host='127.0.0.1',port={1:18732,2:18733,3:18734}[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=5);c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute('SET statement_timeout=20000');q.execute(s,args);v=q.fetchall() if q.description else []
  r['commands'].append({'node':n,'sql':s,'args':args,'result':v});save();return v
 finally:c.close()
def run(cmd,label):
 p=subprocess.run(cmd,capture_output=True,text=True,timeout=60);(out/(label+'.log')).write_text(p.stdout+p.stderr);r['steps'].append({'step':label,'code':p.returncode});save();assert p.returncode==0

def ctl(action,fault=False):
 global stopped,injected
 env=['PGPASSFILE='+str(root/'pgpass')]
 if fault:env+=['LD_PRELOAD='+str(so),'SHARDPG_TEST_ISOLATED=1','SHARDPG_FAULT_TARGET='+str(node/'pg_raft_local_incarnation.witness'),'SHARDPG_FAULT_TRIGGER='+str(trigger),'SHARDPG_FAULT_HIT='+str(hit),'SHARDPG_FAULT_MODE=dirty_fsync']
 cmd=['runuser','-u','postgres','--','env']+env+[pg+'/pg_ctl','-D',str(node),'-w','-t','45']
 cmd+=['-m','fast','stop'] if action=='stop' else ['-l',str(node/'server.log'),'start']
 run(cmd,f'{len(r["steps"]):02}-{action}');stopped=action=='stop'
 if action=='start':injected=fault
try:
 r['original_identity']=sql(2,'SELECT partdist.pg_raft_local_incarnation_status(102010)')[0][0]
 run(['cc','-shared','-fPIC','-Wall','-Wextra','-o',str(so),'/source/pg-raft-src/test/hardstate_fault_inject.c','-ldl'],'build-injector')
 table='public.r29_witness_probe'
 assert sql(1,'SELECT to_regclass(%s)',(table,))[0][0] is None
 # A single pure metadata transaction creates a fenced, empty Citus table.
 # All subsequent bootstrap and status calls use the VACU default.
 create="""BEGIN; SET LOCAL shardpg.first_shard_coordinator=off;
 SET LOCAL citus.shard_replication_factor=1;
 CREATE TABLE public.r29_witness_probe(id bigint PRIMARY KEY,payload text);
 SELECT partdist.shardpg_install_onboarding_fence('public.r29_witness_probe'::regclass);
 SELECT pg_catalog.create_distributed_table('public.r29_witness_probe','id',colocate_with=>'none',shard_count=>2);
 SELECT partdist.shardpg_onboarding_begin('public.r29_witness_probe'::regclass,1);"""
 c=psycopg2.connect(host='127.0.0.1',port=18732,user='postgres',dbname='postgres',passfile=str(root/'pgpass'));c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute('SET statement_timeout=30000');q.execute(create);r['operation_id']=str(q.fetchone()[0]);save();q.execute('COMMIT')
  r['schema_committed']=True;save()
 finally:c.close()
 shards=sql(1,'SELECT partdist.shardpg_onboarding_status(%s::uuid)',(r['operation_id'],))[0][0]['shards'];r['shards']=shards;save()
 target=next(sh for sh in shards if sh['placement_node']==2);gid=target['shard_id'];r['target']=target
 ctl('stop');r['witness_before']=hashlib.sha256((node/'pg_raft_local_incarnation.witness').read_bytes()).hexdigest();r['history_before']=hashlib.sha256((node/'pg_raft_local_incarnation.history').read_bytes()).hexdigest();save();ctl('start',True)
 trigger.write_text('disposable RLI witness dirty fsync injection\n');os.chmod(trigger,0o644)
 end=time.monotonic()+150
 while True:
  result=sql(1,'SELECT partdist.shardpg_onboarding_resume(%s::uuid)',(r['operation_id'],))[0][0];r['attempts'].append(result);save()
  if hit.exists():
   assert result['state']=='bootstrap_unknown',result
   r['failure']=result;r['hit']=hit.read_text();save();break
  assert time.monotonic()<end,result;time.sleep(.5)
 assert 'dirty_fsync' in r['hit']
 assert hashlib.sha256((node/'pg_raft_local_incarnation.history').read_bytes()).hexdigest()!=r['history_before']
 assert hashlib.sha256((node/'pg_raft_local_incarnation.witness').read_bytes()).hexdigest()==r['witness_before']
 r['durable_history_ahead_of_witness']=True
 assert not (node/f'pg_raft_hardstate.{gid}').exists()
 try:sql(2,'SELECT partdist.pg_raft_group_bootstrap_allocated(%s)',(gid,));raise AssertionError('faulted witness accepted')
 except psycopg2.Error as e:r['retry_during_fault']={'sqlstate':e.pgcode,'message':e.diag.message_primary};save()
 trigger.unlink()
 # Recovery must use matching history/witness and the original allocation.
 recovered=sql(2,'SELECT partdist.pg_raft_local_incarnation_status(%s)',(gid,))[0][0];r['recovered_staging']=recovered;save()
 assert recovered['state']=='staging' and recovered['local_incarnation']==1
 end=time.monotonic()+150
 while True:
  result=sql(1,'SELECT partdist.shardpg_onboarding_resume(%s::uuid)',(r['operation_id'],))[0][0];r['attempts'].append(result);save()
  if result['state']=='awaiting_membership':break
  assert time.monotonic()<end,result;time.sleep(.5)
 active=sql(2,'SELECT partdist.pg_raft_local_incarnation_status(%s)',(gid,))[0][0];r['active']=active
 assert active['state']=='active' and active['local_incarnation']==1 and active['authorization_index']==recovered['authorization_index']
 assert sql(2,'SELECT partdist.pg_raft_local_incarnation_status(102010)')[0][0]==r['original_identity']
 ctl('stop');ctl('start',False)
 assert sql(2,'SELECT partdist.pg_raft_group_bootstrap_allocated(%s)',(gid,))[0][0]['already_prepared']
 assert sql(2,'SELECT partdist.pg_raft_local_incarnation_status(%s)',(gid,))[0][0]==active
 assert sql(2,'SELECT partdist.pg_raft_local_incarnation_status(102010)')[0][0]==r['original_identity']
 assert sql(1,'SELECT partdist.shardpg_onboarding_resume(%s::uuid)',(r['operation_id'],))[0][0]['state']=='awaiting_membership'
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out),'operation_id':r['operation_id'],'target':gid,'failure':r['failure'],'retry_during_fault':r['retry_during_fault']}))
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if trigger.exists():trigger.unlink()
 if injected:
  if not stopped:ctl('stop')
  ctl('start',False)
 elif stopped:ctl('start',False)
