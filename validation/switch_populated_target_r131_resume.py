"""Continue only the remaining target-leadership/business assertions after
the original r129 CLI switch and exact SQL retry already committed routing.
Keep its failed post-switch transfer test intact. New real transfer/reply-loss
acceptance is prerequisite; never rewrite the original phase or request IDs.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/switch-populated-target-r129/result.json').read_text())
assert old.get('error') and old['switched']['stage']=='route_committed' and old['retry'][0][0]=='route_committed'
original_transfer=json.loads((root/'evidence/transfer-leader-live-r131/result.json').read_text())
assert original_transfer.get('error') and original_transfer['reply'].startswith('transferred:')
transfer=json.loads((root/'evidence/transfer-leader-live-r131-resume/result.json').read_text());assert transfer['passed']
business=json.loads((root/'evidence/business-vacu-r116/result.json').read_text())
out=root/'evidence/switch-populated-target-r131-resume';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'original_error':old['error'],'transfer_evidence':['transfer-leader-live-r131','transfer-leader-live-r131-resume']}
ports={1:18732,3:18734,49:18749,51:18751};key='move:4:-2147483648:49:51'
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),
   connect_timeout=10,options='-c statement_timeout=90000 -c lock_timeout=2000 -c citus.override_table_visibility=false',application_name='r131-switch-remaining');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
try:
 r['changes']=sql(1,'SELECT group_id,change_action,change_id FROM partdist.scale_operation_change WHERE operation_key=%s ORDER BY group_id,change_action',(key,))
 assert json.loads(json.dumps(r['changes'],default=str))==old['changes']
 r['membership']={n:sql(n,'SELECT partdist.pg_raft_membership_status(102012)')[0][0] for n in (3,49,51)}
 assert all(m['phase']=='stable' and m['committed_voters']==[3,51] and m['learners']==[] for m in r['membership'].values())
 assert not r['membership'][49]['local_voter']
 r['source_storage']=sql(49,'SELECT local_oid,relfilenode,EXISTS(SELECT 1 FROM pg_class c WHERE c.oid=i.local_oid) FROM partdist.shard_identity i WHERE global_shard_id=102012')
 assert json.loads(json.dumps(r['source_storage'],default=str))==old['source_storage']
 # If restart changed the prior leader to51, the fault test transferred to3.
 # Prove the migrated copy through its authenticated recovery proof in that
 # case; read only on its legitimate current leader, preserving read fences.
 leader=next(n for n,m in r['membership'].items() if m['role']=='leader')
 assert leader==transfer['target']
 r['target_business_proof']=transfer['post_proof']
 r['business']=sql(leader,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_102012 WHERE id=%s',(business['chosen']['102012'],))
 assert r['business']==[(business['chosen']['102012'],256,business['payload_checksums']['102012'])]
 r['route']=sql(1,'SELECT primary_node,primary_term FROM partdist.partition_map WHERE partition_id=102012')[0]
 assert r['route']==(leader,r['membership'][leader]['current_term'])
 r['vacu']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count()")[0] for n in ports}
 assert all(v==('on',0,0) for v in r['vacu'].values())
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
