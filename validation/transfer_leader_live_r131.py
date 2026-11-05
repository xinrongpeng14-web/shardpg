"""Real data-group leadership transfer after deliberately discarding the real
campaign reply at its caller. No vote or leader state is fabricated. Verify
the destination actually leads and unchanged membership/business data. This
is simulated reply loss, not a network partition or physical power loss.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-transfer-r131-r2/result.json').read_text())['passed']
assert json.loads((root/'evidence/outcome-r116-before-r117/result.json').read_text())['passed']
out=root/'evidence/transfer-leader-live-r131';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]};ports={1:18732,3:18734,51:18751}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def connect(n):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),
  connect_timeout=10,options='-c statement_timeout=600000 -c lock_timeout=2000',application_name='r131-transfer-reply-loss')
 c.autocommit=True;return c
def execute(c,n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save()
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:item['seconds']=time.time()-item['at'];save()
def sql(n,s,args=()):
 c=connect(n)
 try:return execute(c,n,s,args)
 finally:c.close()
def retry(n,s,args=()):
 deadline=time.monotonic()+900
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014','08006') and not (e.pgcode=='P0001' and 'stable committed data leader configuration' in str(e)):raise
  assert time.monotonic()<deadline,'readiness did not converge; original replicas retained';time.sleep(5)
try:
 r['before']={n:sql(n,'SELECT partdist.pg_raft_membership_status(102012)')[0][0] for n in (3,51)}
 source=next(n for n,m in r['before'].items() if m['role']=='leader');target=51 if source==3 else 3
 assert all(m['committed_voters']==[3,51] and m['phase']=='stable' and not m['learners'] for m in r['before'].values())
 r['source']=source;r['target']=target
 r['pre_proof']=retry(source,'SELECT partdist.pg_raft_group_verify_replicas(102012)')[0][0]
 c=connect(source)
 try:
  execute(c,source,'SET pg_raft.test_transfer_drop_campaign_reply=on')
  r['reply']=execute(c,source,'SELECT partdist.pg_raft_group_transfer_leader(102012,%s,90000)',(target,))[0][0]
 finally:c.close()
 assert r['reply'].startswith('transferred:'),r['reply']
 deadline=time.monotonic()+600
 while True:
  r['after']={n:sql(n,'SELECT partdist.pg_raft_membership_status(102012)')[0][0] for n in (3,51)}
  m=r['after'][target]
  route=sql(1,'SELECT primary_node,primary_term FROM partdist.partition_map WHERE partition_id=102012')[0]
  if m['role']=='leader' and m['current_term']>r['before'][source]['current_term'] and route==(target,m['current_term']):break
  assert time.monotonic()<deadline,'transfer response did not correspond to actual target leadership';time.sleep(5)
 for n,m in r['after'].items():
  for key in ('generation','config_index','config_term','committed_voters','learners','phase'):
   assert m[key]==r['before'][n][key],(n,key)
 assert r['after'][source]['role']=='follower'
 # A follower asked to transfer to itself cannot report already_leader.
 try:
  sql(source,'SELECT partdist.pg_raft_group_transfer_leader(102012,%s,90000)',(source,))
  raise AssertionError('follower self-transfer incorrectly claimed success')
 except psycopg2.Error as e:assert e.pgcode=='P0001' and 'leader' in str(e)
 assert sql(target,'SELECT partdist.pg_raft_group_transfer_leader(102012,%s,90000)',(target,))==[('already_leader',)]
 r['post_proof']=retry(target,'SELECT partdist.pg_raft_group_verify_replicas(102012)')[0][0]
 retry(1,'SELECT * FROM shardpg.sync_replica_route(102012)')
 for version in ('r116','r129'):
  path=root/f'evidence/business-vacu-{version}/result.json'
  if not path.exists():
   assert version=='r129';continue
  b=json.loads(path.read_text())
  if version=='r129' and not b.get('passed'):
   raise AssertionError('do not transfer while the new VACU business outcome remains unverified')
  rows=sql(target,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_102012 WHERE id=%s',(b['chosen']['102012'],))
  assert rows==[(b['chosen']['102012'],256,b['payload_checksums']['102012'])]
  r.setdefault('business_rows',{})[version]=rows
 r['fault_defaults']={n:sql(n,"SELECT current_setting('pg_raft.test_transfer_drop_campaign_reply')")[0][0] for n in ports}
 assert set(r['fault_defaults'].values())=={'off'}
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
