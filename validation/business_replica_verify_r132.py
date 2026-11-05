"""Verify the new VACU commit/rollback on both physical replicas, not only
the routed leader reads. Preserve the original committed descriptor prefix
across rollback and check native/VACU transaction completion on every active
address. This performs real authenticated replica recovery verification.
"""
import hashlib,json,pathlib,socket,struct,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
business=json.loads((root/'evidence/business-vacu-r129/result.json').read_text());assert business['committed']
continuation=json.loads((root/'evidence/business-vacu-r129-resume3-r133/result.json').read_text());assert continuation['passed']
restart=json.loads((root/'evidence/membership-restart-r130-resume/result.json').read_text());assert restart['passed']
original=json.loads((root/'evidence/business-vacu-r116/result.json').read_text())
out=root/'evidence/business-replica-verify-r132';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'proofs':{},'rows':{}}
ports={1:18732,2:18733,3:18734,49:18749,51:18751,57:18757}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),
   connect_timeout=20,options='-c statement_timeout=600000 -c lock_timeout=2000',application_name='r132-business-replica-proof');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary or str(e),'detail':e.diag.message_detail};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
def retry(n,s,args=()):
 deadline=time.monotonic()+900
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014','08006') and not isinstance(e,psycopg2.OperationalError):raise
  assert time.monotonic()<deadline,'post-transaction recovery remains unverified';time.sleep(5)
def prefix(g):
 b=(root/f'node51/pg_raft_durable_log.{g}').read_bytes();assert b[:8]==b'SRLOG004'
 assert struct.unpack_from('<I',b,8)[0]==4
 offset=64;entries={};commit=0
 while offset<len(b):
  magic,kind,seq,index,term,n,flags,crc=struct.unpack_from('<IIQQQIII',b,offset)
  assert magic==0x314c4452 and offset+44+n<=len(b)
  payload=b[offset+44:offset+44+n];offset+=44+n
  if kind==1:entries[index]=(term,hashlib.sha256(payload).hexdigest())
  elif kind==2:entries={i:v for i,v in entries.items() if i<=index}
  elif kind==3:commit=index
  elif kind==4:raise AssertionError('unexpected compaction in retained-prefix acceptance')
 return commit,entries
try:
 r['registered']=retry(1,'SELECT node_id FROM partdist.node_map WHERE status=\'active\' ORDER BY node_id')
 nodes=[n for (n,) in r['registered']];assert set(nodes)<=set(ports)
 deadline=time.monotonic()+300
 while True:
  r['transactions']={n:retry(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)")[0] for n in nodes}
  if all(v==('on',0,0,0) for v in r['transactions'].values()):break
  assert time.monotonic()<deadline,'new VACU transaction cleanup remains pending';time.sleep(5)
 for g in (102012,102013):
  leader=retry(1,'SELECT primary_node FROM partdist.partition_map WHERE partition_id=%s::oid',(g,))[0][0]
  assert leader in (3,51)
  r['proofs'][g]=retry(leader,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
  proof=r['proofs'][g]
  assert proof['state']=='voting_replicas_verified' and proof['committed_voters']==[3,51]
  assert proof['verified_commit_index']>business['pre_write_proofs'][str(g)]['verified_commit_index']
  expected=sorted((b['chosen'][str(g)],256,b['payload_checksums'][str(g)]) for b in (original,business))
  r['rows'][g]=retry(leader,f'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_{g} WHERE id=ANY(%s::bigint[]) ORDER BY id',([row[0] for row in expected],))
  assert r['rows'][g]==expected
  before=restart['disk_prefix_before'][str(g)];commit,entries=prefix(g)
  assert commit>=before['commit'] and all(entries[int(i)]==tuple(v) for i,v in before['entries'].items())
  assert not retry(49,'SELECT partdist.pg_raft_group_lifetime_status(%s)',(g,))[0][0]['present']
 r['original_committed_prefix_preserved']=True
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save()
 for n in (1,3,51):
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-200000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
