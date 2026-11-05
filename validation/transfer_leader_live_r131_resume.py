"""Complete remaining assertions after the real reply-loss transfer succeeded.
The original connection-timeout failure is retained. Never send another
campaign, change membership or bypass a read fence to finish this check.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/transfer-leader-live-r131/result.json').read_text())
assert old.get('error') and 'timeout expired' in old['error']
assert old['reply'].startswith('transferred:')
source,target=old['source'],old['target']
assert old['after'][str(target)]['role']=='leader'
assert old['after'][str(source)]['role']=='follower'
out=root/'evidence/transfer-leader-live-r131-resume';out.mkdir(exist_ok=False)
r={'scope':__doc__,'original_error':old['error'],'source':source,'target':target,'calls':[]}
ports={1:18732,3:18734,51:18751}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),
   connect_timeout=20,options='-c statement_timeout=600000 -c lock_timeout=2000',application_name='r131-transfer-remaining');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary or str(e),'detail':e.diag.message_detail};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
def retry(n,s,args=()):
 # Only repeat observations, proof generation and the existing idempotent
 # route reconciliation. Leadership mutations are outside this helper.
 deadline=time.monotonic()+900
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014','08006') and not isinstance(e,psycopg2.OperationalError):raise
  assert time.monotonic()<deadline,'remaining verification did not converge';time.sleep(5)
try:
 r['after']={n:retry(n,'SELECT partdist.pg_raft_membership_status(102012)')[0][0] for n in (3,51)}
 assert r['after'][target]['role']=='leader' and r['after'][source]['role']=='follower'
 assert r['after'][target]['current_term']>old['before'][str(source)]['current_term']
 for n,m in r['after'].items():
  for k in ('generation','config_index','config_term','committed_voters','learners','phase'):
   assert m[k]==old['before'][str(n)][k],(n,k)
 try:
  sql(source,'SELECT partdist.pg_raft_group_transfer_leader(102012,%s,90000)',(source,))
  raise AssertionError('follower self-transfer falsely claimed success')
 except psycopg2.Error as e:
  assert e.pgcode in ('XX000','P0001') and 'leader' in str(e)
  r['follower_self_rejected']={'code':e.pgcode,'message':e.diag.message_primary}
 assert sql(target,'SELECT partdist.pg_raft_group_transfer_leader(102012,%s,90000)',(target,))==[('already_leader',)]
 r['post_proof']=retry(target,'SELECT partdist.pg_raft_group_verify_replicas(102012)')[0][0]
 r['route_sync']=retry(1,'SELECT * FROM shardpg.sync_replica_route(102012)')
 r['route']=retry(1,'SELECT primary_node,primary_term FROM partdist.partition_map WHERE partition_id=102012')[0]
 assert r['route']==(target,r['after'][target]['current_term'])
 b=json.loads((root/'evidence/business-vacu-r116/result.json').read_text())
 r['business_rows']=retry(target,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_102012 WHERE id=%s',(b['chosen']['102012'],))
 assert r['business_rows']==[(b['chosen']['102012'],256,b['payload_checksums']['102012'])]
 r['fault_defaults']={n:retry(n,"SELECT current_setting('pg_raft.test_transfer_drop_campaign_reply')")[0][0] for n in ports}
 assert set(r['fault_defaults'].values())=={'off'}
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
