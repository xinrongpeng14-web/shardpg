"""Nonempty business learners on node51, preserving a previously copied shard.
Uses product invitations/baseline/import/admission and coordinator request IDs.
Normal node51 restart verifies both copies before voting changes or cleanup.
This stage alone does not claim full migration, cleanup or scaling acceptance.
"""
import json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
business=json.loads((root/'evidence/business-vacu-r110/result.json').read_text());assert business.get('passed')
out=root/'evidence/business-learner-r111';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'groups':{},'steps':[]};ports={1:18732,3:18734,49:18749,51:18751}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def query(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=300000 -c lock_timeout=2000',application_name='r111-business-learner');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:
  if c:c.close()
  x['seconds']=time.time()-x['at'];save()
def retry(n,s,args=()):
 deadline=time.monotonic()+360
 while True:
  try:return query(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in ('55P03','55000','57014','08006'):raise
   if time.monotonic()>=deadline:raise
   time.sleep(3)
def note(g,stage,outcome,detail):
 return query(1,'SELECT partdist.scale_operation_note_remote(%s,\'move_replica\',49,51,%s::bigint[],%s,%s,%s::jsonb)',(r['groups'][g]['key'],[g],stage,outcome,json.dumps(detail)))[0][0]
def member(n,g):return query(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0]
def data(g):
 # Read only the exact physical shard, without bypassing business settings.
 assert g in (102012,102013)
 return query(51,f'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_{g} ORDER BY id')
def expected(g):return [(business['chosen'][str(g)],32768,business['payload_checksums'][str(g)])]
def stopstart(action):
 x={'node':51,'action':action,'at':time.time()};r['steps'].append(x);save()
 args=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/'node51'),'-w','-t','60']
 args+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node51/server.log'),'start']
 p=subprocess.run(args,capture_output=True,text=True,timeout=75);(out/(action+'-51.log')).write_text(p.stdout+p.stderr);x['code']=p.returncode;save();assert p.returncode==0
try:
 for g in (102013,102012):
  bucket=query(1,'SELECT to_jsonb(b) FROM partdist.colocated_bucket(%s) b',(str(g),))[0][0]
  assert bucket['sids']==[g]
  source=query(1,'SELECT primary_node FROM partdist.partition_map WHERE partition_id=%s::oid',(g,))[0][0]
  assert source in (3,49)
  before=member(source,g);assert before['role']=='leader' and before['committed_voters']==[3,49] and not before['learners']
  r['groups'][g]={'key':f"move:{bucket['colocationid']}:{bucket['minv']}:49:51",'source':source,'before':before};save()
  if g==102012:
   r['first_copy_before_second']=data(102013);assert r['first_copy_before_second']==expected(102013)
   r['other_identity_before']=query(51,'SELECT global_shard_id,local_oid,relfilenode FROM partdist.shard_identity ORDER BY 1')
  note(g,'intent','confirmed',{'group':g,'source_leader':source,'source_config':before})
  invite=query(1,'SELECT partdist.scale_operation_change_id_remote(%s,%s,\'learner_add\')',(r['groups'][g]['key'],g))[0][0]
  r['groups'][g]['invitation']=str(invite);save()
  note(g,'target_prepared','unknown',{'invitation':str(invite)})
  index=retry(source,'SELECT partdist.pg_raft_group_add_learner(%s,51,%s::uuid)',(g,str(invite)))[0][0]
  assert index>0;r['groups'][g]['invitation_index']=index
  r['groups'][g]['storage']=retry(51,'SELECT partdist.prepare_learner_storage(%s,%s,%s::uuid)',(g,source,str(invite)))[0][0]
  note(g,'target_prepared','confirmed',r['groups'][g]['storage'])
  note(g,'baseline_replayed','unknown',{'invitation':str(invite)})
  deadline=time.monotonic()+900
  while True:
   b=retry(source,'SELECT partdist.pg_raft_group_prepare_learner_baseline(%s,51,%s::uuid)',(g,str(invite)))[0][0]
   r['groups'][g]['baseline']=b;save()
   if b['state']=='baseline_committed':break
   assert time.monotonic()<deadline,'baseline did not reach its original committed END';time.sleep(3)
  r['groups'][g]['restore']=retry(51,'SELECT partdist.restore_learner_baseline(%s,%s,%s::uuid,120000)',(g,source,str(invite)))[0][0]
  r['groups'][g]['admission']=retry(51,'SELECT partdist.pg_raft_group_admit_learner(%s,%s,%s::uuid)',(g,source,str(invite)))[0][0]
  assert r['groups'][g]['admission']['state']=='learner_admitted'
  r['groups'][g]['proof']=retry(source,'SELECT partdist.pg_raft_group_verify_learner(%s,51)',(g,))[0][0]
  assert r['groups'][g]['proof']['state']=='learner_verified'
  r['groups'][g]['data']=data(g);assert r['groups'][g]['data']==expected(g)
  note(g,'baseline_replayed','confirmed',{'admission':r['groups'][g]['admission'],'proof':r['groups'][g]['proof'],'data':r['groups'][g]['data']})
  r['groups'][g]['restart_pre']=query(1,'SELECT partdist.replica_restart_record_remote(%s,%s,\'pre\')',(r['groups'][g]['key'],g))[0][0]
  save()
 r['first_copy_after_second']=data(102013);assert r['first_copy_after_second']==r['first_copy_before_second']
 r['other_identity_after']=query(51,'SELECT global_shard_id,local_oid,relfilenode FROM partdist.shard_identity WHERE global_shard_id=102013 ORDER BY 1');assert r['other_identity_after']==r['other_identity_before']
 assert query(51,'SELECT count(*) FROM pg_prepared_xacts')[0][0]==0
 stopstart('stop');stopstart('start')
 for g in (102013,102012):
  source=r['groups'][g]['source']
  r['groups'][g]['restart_proof']=retry(source,'SELECT partdist.pg_raft_group_verify_learner(%s,51)',(g,))[0][0]
  r['groups'][g]['restart_post']=retry(1,'SELECT partdist.replica_restart_record_remote(%s,%s,\'post\')',(r['groups'][g]['key'],g))[0][0]
  r['groups'][g]['data_after_restart']=data(g);assert r['groups'][g]['data_after_restart']==expected(g)
  m=member(51,g);assert not m['local_voter'] and m['committed_voters']==[3,49] and m['learners']==[51]
  note(g,'restart_verified','confirmed',r['groups'][g]['restart_post'])
  note(g,'learner_ready','confirmed',r['groups'][g]['restart_proof'])
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out),'source_cleanup_allowed':False}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
