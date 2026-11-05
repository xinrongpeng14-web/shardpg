"""Authenticate actual retained images through Raft recovery on both current
voters before archiving legacy warnings. No manual marker deletion or metadata
repair. Negative checks keep every original marker. Retired source stays intact.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');ports={3:18734,51:18751}
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
for label in ('upgrade-recovery-r124','log-image-live-r124','log-image-corruption-r124'):
 assert json.loads((root/'evidence'/label/'result.json').read_text())['passed']
out=root/'evidence/reconcile-handover-r124';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'warnings':{},'recovered':{},'proofs':{}}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=(),fault=0):
 item={'node':n,'sql':s,'args':args,'fault':fault,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options=f'-c statement_timeout=600000 -c lock_timeout=5000 -c shardpg.test_replica_observation_fault={fault}',application_name='r124-handover-reconcile');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall();return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
def retry(n,s,args=(),fault=0,budget=900):
 deadline=time.monotonic()+budget
 while True:
  try:return sql(n,s,args,fault)
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014','08006'):raise
   assert time.monotonic()<deadline,'keep original markers and request; recovery prerequisite remains pending';time.sleep(4)
try:
 for n,oid in ((3,26233),(51,18496)):
  marker=root/f'node{n}/pg_parwal/{oid}/diverged';r['warnings'][n]=marker.read_text();save()
 for statement,args,code in [
  ('SELECT partdist.finish_handover_reconciliation(18496,%s,%s::jsonb)',(r['warnings'][51].strip(),'{}'),'55000'),
  ('BEGIN; SELECT partdist.pg_raft_group_reconcile_handover_warning(102013)',(),'25001'),
  ('BEGIN; SELECT partdist.handover_image_observation(102013)',(),'25001')]:
  try:sql(51,statement,args);raise AssertionError('unguarded warning archival or transaction unexpectedly accepted')
  except psycopg2.Error as e:assert e.pgcode==code,(e.pgcode,str(e))
 for fault in (1,2,3,4):
  try:retry(51,'SELECT partdist.pg_raft_group_reconcile_handover_warning(102013)',fault=fault);raise AssertionError('incomplete physical evidence unexpectedly accepted')
  except psycopg2.Error as e:assert e.pgcode=='XX001' and f'mismatch at stage {fault}' in str(e)
  for n,oid in ((3,26233),(51,18496)):assert (root/f'node{n}/pg_parwal/{oid}/diverged').read_text()==r['warnings'][n]
 for n,oid in ((3,26233),(51,18496)):
  result=retry(n,'SELECT partdist.pg_raft_group_reconcile_handover_warning(102013)')[0][0]
  r['recovered'][n]=result;save();assert result['state']=='warning_reconciled'
  marker=root/f'node{n}/pg_parwal/{oid}/diverged';archive=pathlib.Path(result['archive'])
  assert archive.parent==marker.parent and archive.read_text()==r['warnings'][n] and not marker.exists()
  proof=json.loads(pathlib.Path(str(archive)+'.json').read_text());r['proofs'][n]=proof;save()
  assert len(proof['peers'])==1
  for observed in [proof['local']]+proof['peers']:
   assert observed['log_images']['physical_images_verified'] and observed['log_images']['verified_through_plsn']==observed['recovery']['physical_plsn']
   assert observed['log_images']==proof['local']['log_images'] and observed['fingerprint']==proof['local']['fingerprint'] and observed['schema']==proof['local']['schema']
  assert retry(n,'SELECT partdist.pg_raft_group_reconcile_handover_warning(102013)')[0][0]['state']=='no_warning'
  r.setdefault('physical',{})[n]=retry(n,'SELECT partdist.replica_physical_status(102013)')[0][0]
  assert r['physical'][n]['physical_ready'];save()
 # The removed source has not been archived or deleted by voter recovery.
 assert (root/'node49/pg_parwal/18187/diverged').is_file()
 r['members']={n:sql(n,'SELECT partdist.pg_raft_membership_status(102013)')[0][0] for n in (3,51)}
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
