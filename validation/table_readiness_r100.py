"""Real table-level readiness over both admitted data groups; preserve all business write fences. Not table activation or business migration."""
import pathlib,json,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/original-recovery-restart-r96/result.json').read_text())['passed']
assert json.loads((root/'evidence/upgrade-verification-report-r100/result.json').read_text())['passed']
out=root/'evidence/table-readiness-r100';out.mkdir(exist_ok=False);ports={1:18732,2:18733,3:18734,49:18749};r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save();c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=300000 -c lock_timeout=2000');c.autocommit=True
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:c.close();x['seconds']=time.time()-x['at'];save()
def fences():return {n:sql(n,"SELECT conrelid,conname,convalidated,pg_get_expr(conbin,conrelid) FROM pg_constraint WHERE conname IN ('shardpg_onboarding_write_fence','shardpg_learner_write_fence') ORDER BY 1,2") for n in ports}
try:
 r['compatibility_fix']='PG16 database locale from pg_database, not removed lc_collate/lc_ctype GUCs'
 for n in (1,2,3,49):
  sql(n,'SET citus.enable_ddl_propagation=off;'+pathlib.Path('/source/pg-partdist-src/sql/replica_schema.sql').read_text())
 r['fences_before']=fences()
 r['schema_signatures']={}
 for n in (3,49):
  for gid,oid in sql(n,'SELECT global_shard_id,local_oid FROM partdist.shard_identity WHERE global_shard_id IN (102012,102013) ORDER BY 1'):
   r['schema_signatures'][f'{n}:{gid}']=sql(n,'SELECT partdist.replica_schema_signature(%s::oid),partdist.shard_mvcc_status(%s::oid)',(oid,oid))
 r['schema_readiness']=sql(1,"SELECT partdist.replica_schema_readiness(operation_id) FROM partdist.shardpg_onboarding_operation WHERE table_oid='public.r29_witness_probe'::regclass")[0][0]
 assert r['schema_readiness']
 r['routes']={g:sql(1,'SELECT * FROM shardpg.sync_replica_route(%s)',(g,)) for g in (102012,102013)}
 deadline=time.monotonic()+420
 while True:
  try:r['proof']=sql(1,"SELECT partdist.shardpg_onboarding_readiness('public.r29_witness_probe'::regclass)")[0][0];break
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014'):raise
  assert time.monotonic()<deadline,'table readiness did not converge';time.sleep(3)
 p=r['proof'];assert p['state']=='table_replicas_verified' and not p['write_fence_removed'] and not p['source_cleanup_allowed'] and p['requested_followers']==1
 assert sorted(x['group_id'] for x in p['shards'])==[102012,102013] and all(x['proof']['committed_voters']==[3,49] for x in p['shards'])
 r['fences_after']=fences();assert r['fences_before']==r['fences_after']
 r['vacu_prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports};assert all(x==('on',0) for x in r['vacu_prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-180000:])
 raise
