"""Continue only after the recorded original COMMIT and ROLLBACK. Resolve
read-only transaction 81925's unknown response through original durable records;
never redo the writes or rollback. Retry only fresh read-only verification.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/business-vacu-r129/result.json').read_text());assert old['committed']
previous=json.loads((root/'evidence/business-vacu-r129-resume-r132/result.json').read_text())
assert previous['rollback_acknowledged'] and previous.get('error') and not previous.get('passed')
assert json.loads((root/'evidence/historical-coordinator-recovery-r133-r2/result.json').read_text())['passed']
out=root/'evidence/business-vacu-r129-resume3-r133';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'original_commit':81921,'unknown_read_only':81925}
ports={1:18732,2:18733,3:18734,49:18749,51:18751,57:18757}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),
   connect_timeout=20,options='-c statement_timeout=300000 -c lock_timeout=2000',application_name='r133-read-only-continuation');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary or str(e),'detail':e.diag.message_detail};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
def drain():
 deadline=time.monotonic()+600
 while True:
  r['transactions']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT coalesce(jsonb_agg(to_jsonb(t)),'[]') FROM partdist.dtx_coord_tx t)")[0] for n in ports}
  if all(v==('on',0,0,[]) for v in r['transactions'].values()):break
  assert time.monotonic()<deadline,'original transaction did not automatically finish; preserve evidence'
  time.sleep(5)
try:
 drain()
 r['unknown_read_decisions']={}
 for n in (3,51):
  oid,bound=sql(n,'SELECT local_oid,partdist.pg_raft_group_committed_plsn(102013) FROM partdist.shard_identity WHERE global_shard_id=102013')[0]
  rows=sql(n,'SELECT g,d.* FROM generate_series(1,%s) g CROSS JOIN LATERAL partdist.partwal_read_dtx_record(%s::oid,g) d WHERE d.dtxid=81925 ORDER BY g',(bound,oid))
  r['unknown_read_decisions'][n]=rows
  verdicts={row[5] for row in rows if row[1]==2}
  assert len(verdicts)==1 and verdicts<={1,2},('no unique durable read-only outcome',n,rows)
 assert r['unknown_read_decisions'][3]==r['unknown_read_decisions'][51]
 chosen=list(old['chosen'].values())
 expected=sorted((i,256,old['payload_checksums'][g]) for g,i in old['chosen'].items())
 deadline=time.monotonic()+600
 while True:
  try:
   r['after_rollback']=sql(1,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id',(chosen,))
   break
  except psycopg2.Error as e:
   if e.pgcode not in ('40001','55P03','08006') and not isinstance(e,psycopg2.OperationalError):raise
  assert time.monotonic()<deadline,'read-only verification did not converge'
  drain()
 assert r['after_rollback']==expected
 drain()
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 for n in (1,3,51):
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-300000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
