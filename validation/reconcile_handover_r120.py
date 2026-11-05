"""Actual proof-bearing recovery of the r119 promotion warning; no manual marker deletion or metadata edits. Preserve original evidence and all business rows."""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r120-r2/result.json').read_text())['passed']
out=root/'evidence/reconcile-handover-r120';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]};ports={1:18732,3:18734,49:18749,51:18751};key='move:4:0:49:51'
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=600000 -c lock_timeout=2000',application_name='r120-handover-reconcile');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
def retry(n,s,args=(),budget=1200):
 deadline=time.monotonic()+budget
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014','08006','XX000'):raise
   assert time.monotonic()<deadline,'original warning and replicas retained; recovery prerequisite remains pending';time.sleep(5)
try:
 marker=root/'node51/pg_parwal/18496/diverged';assert marker.is_file()
 r['warning_before']=marker.read_text();r['warning_sha256']=hashlib.sha256(marker.read_bytes()).hexdigest();save()
 for statement,params,code in [
  ('SELECT partdist.finish_handover_reconciliation(18496,%s,%s::jsonb)',(r['warning_before'].strip(),'{}'),'55000'),
  ('BEGIN; SELECT partdist.pg_raft_group_reconcile_handover_warning(102013)',(),'25001')]:
  try:sql(51,statement,params);raise AssertionError('unguarded warning archival unexpectedly allowed')
  except psycopg2.Error as e:assert e.pgcode==code,(e.pgcode,str(e))
  assert hashlib.sha256(marker.read_bytes()).hexdigest()==r['warning_sha256']
 r['recovered']=retry(51,'SELECT partdist.pg_raft_group_reconcile_handover_warning(102013)')[0][0]
 assert r['recovered']['state']=='warning_reconciled'
 archive=pathlib.Path(r['recovered']['archive']);assert archive.parent==marker.parent and archive.read_text()==r['warning_before'] and not marker.exists()
 proof=json.loads(pathlib.Path(str(archive)+'.json').read_text());r['proof']=proof
 assert len(proof['peers'])>=1 and all(p['fingerprint']==proof['local']['fingerprint'] and p['schema']==proof['local']['schema'] and p['warning'] is None for p in proof['peers'])
 r['repeat']=retry(51,'SELECT partdist.pg_raft_group_reconcile_handover_warning(102013)')[0][0];assert r['repeat']['state']=='no_warning'
 r['physical']=retry(51,'SELECT partdist.replica_physical_status(102013)')[0][0];assert r['physical']['physical_ready']
 r['members']={n:sql(n,'SELECT partdist.pg_raft_membership_status(102013)')[0][0] for n in (3,49,51)}
 leader=next(n for n in (3,51) if r['members'][n]['role']=='leader')
 old=json.loads((root/'evidence/business-vacu-r116/result.json').read_text())
 r['business']=retry(leader,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_102013 WHERE id=%s',(old['chosen']['102013'],))
 assert r['business']==[(old['chosen']['102013'],256,old['payload_checksums']['102013'])]
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
