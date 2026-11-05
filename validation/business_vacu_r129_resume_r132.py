"""Continue assertions after the original acknowledged 81921 COMMIT and
asynchronous read failure. Do not repeat its inserts or COMMIT. Exercise a new
real two-worker ROLLBACK, then require automatic coordinator/native cleanup.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/business-vacu-r129/result.json').read_text())
assert old['committed'] and old.get('error') and not old.get('passed')
assert json.loads((root/'evidence/rejected-transaction-r132/result.json').read_text())['passed']
out=root/'evidence/business-vacu-r129-resume-r132';out.mkdir(exist_ok=False)
r={'scope':__doc__,'original_commit_dtxid':81921,'calls':[]}
ports={1:18732,2:18733,3:18734,49:18749,51:18751,57:18757}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def conn(n):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),
  connect_timeout=20,options='-c statement_timeout=300000 -c lock_timeout=2000',application_name='r132-real-vacu-continuation');c.autocommit=True;return c
def execute(c,n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save()
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary or str(e),'detail':e.diag.message_detail};raise
 finally:item['seconds']=time.time()-item['at'];save()
def sql(n,s,args=()):
 c=conn(n)
 try:return execute(c,n,s,args)
 finally:c.close()
def read(s,args):
 deadline=time.monotonic()+300
 while True:
  try:return sql(1,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in ('40001','55P03'):raise
  assert time.monotonic()<deadline,'read of acknowledged commit did not converge';time.sleep(5)
c=None
try:
 chosen={int(k):v for k,v in old['chosen'].items()}
 expected=sorted((chosen[g],256,old['payload_checksums'][str(g)]) for g in chosen)
 check='SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id'
 r['after_original_commit']=read(check,(list(chosen.values()),));assert r['after_original_commit']==expected
 r['leaders']=sql(1,'SELECT partition_id,primary_node FROM partdist.partition_map WHERE partition_id IN (102012,102013) ORDER BY partition_id')
 assert len({n for g,n in r['leaders']})==2,'require two actual worker branches'
 c=conn(1);r['rollback_driver_pid']=execute(c,1,'SELECT pg_backend_pid()')[0][0]
 execute(c,1,'BEGIN')
 for i in chosen.values():execute(c,1,"UPDATE public.r29_witness_probe SET payload='rolled-back-r132' WHERE id=%s",(i,))
 r['inside_rollback']=execute(c,1,check,(list(chosen.values()),))
 assert all(row[1]==len('rolled-back-r132') for row in r['inside_rollback'])
 execute(c,1,'ROLLBACK');r['rollback_acknowledged']=True;save();c.close();c=None
 r['after_rollback']=read(check,(list(chosen.values()),));assert r['after_rollback']==expected
 deadline=time.monotonic()+600
 while True:
  r['transactions']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)")[0] for n in ports}
  if all(v==('on',0,0,0) for v in r['transactions'].values()):break
  assert time.monotonic()<deadline,'coordinator/native/VACU completion remains pending';time.sleep(5)
 r['route_original']=sql(1,'SELECT * FROM partdist.dtx_route WHERE gxid IN (81921,81922)');assert not r['route_original']
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if c:c.close()
 for n in (1,3,51):
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-300000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
