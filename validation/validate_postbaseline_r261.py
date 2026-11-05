"""Real retained business WAL/page/CLOG comparison after a complete baseline.
Read-only evidence: never arms replay, changes membership or archives warnings.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/postbaseline-images-r261';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'proofs':{},'errors':{}}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
try:
 end=time.monotonic()+1800
 while True:
  p=json.loads((root/'evidence/upgrade-recovery-r259/result.json').read_text())
  assert not p.get('error'),p.get('error')
  if p.get('passed'):break
  assert time.monotonic()<end;time.sleep(5)
 for n,port,oid in ((51,18751,18496),(3,18734,26233),(47,18747,27054)):
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r261-image-proof');c.autocommit=True
  def sql(s,args=()):
   x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
   try:
    with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
   except psycopg2.Error as e:
    x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'context':e.diag.context};raise
   finally:x['seconds']=time.time()-x['at'];save()
  warning=root/f'node{n}/pg_parwal/{oid}/diverged'
  before=hashlib.sha256(warning.read_bytes()).hexdigest();r.setdefault('warnings_before',{})[n]=before;save()
  try:
   assert sql('SELECT * FROM partdist.dtx_peek(102012,139265)')==[(2,0)]
   assert sql('SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)')==[(0,0,0)]
   boundary=sql('SELECT partdist.pg_raft_group_committed_plsn(102013)')[0][0]
   result=sql('SELECT partdist.shard_log_image_status(%s::oid,%s)',(oid,boundary))[0][0]
   assert result['format']=='retained_full_images_v2' and result['physical_images_verified'] and not result['warning_archival_authorized']
   r['proofs'][n]=result;save()
  except BaseException as e:r['errors'][n]=repr(e);save()
  finally:
   c.close();assert hashlib.sha256(warning.read_bytes()).hexdigest()==before
 assert len(r['proofs'])==3 and not r['errors'],r['errors']
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:save()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
