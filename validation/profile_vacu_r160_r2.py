"""Observe real VACU prepare timing without changing timeouts or protocol.
First commit a real two-shard read, then one new write only if that succeeded.
Never repeat either failed transaction. Low-rate SQL sampling is diagnostic
load, not a throughput benchmark or a replacement for normal acceptance.
"""
import concurrent.futures,hashlib,json,pathlib,socket,threading,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/foreground-refresh-r159/result.json').read_text())['passed']
old=json.loads((root/'evidence/observe-business-r159-r160/result.json').read_text())
assert old['observation_complete']
assert all(old['nodes'][str(n)]['groups']['102012']['canonical']==[[2,0]] for n in (3,51))
prior=json.loads((root/'evidence/profile-vacu-r160/result.json').read_text());assert prior.get('error') and not prior['transactions']
out=root/'evidence/profile-vacu-r160-r2';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'transactions':{},'sampling_errors':[]};guard=threading.Lock();stop=threading.Event()
ports={1:18732,3:18734,51:18751}
def save():
 with guard:
  p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def conn(n,label):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],dbname='postgres',user='postgres',passfile=str(root/'pgpass'),connect_timeout=20,
  options='-c statement_timeout=300000 -c lock_timeout=2000',application_name='r160-vacu-'+label)
 c.autocommit=True;return c
def sql(c,s,args=()):
 x={'pid':c.get_backend_pid(),'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save();print(s,flush=True)
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'context':e.diag.context};raise
 finally:x['seconds']=time.time()-x['at'];save()
def sample(n,c):
 try:
  with c.cursor() as q:q.execute('SET statement_timeout=4000')
  with (out/f'samples-node{n}.jsonl').open('w') as f:
   while not stop.is_set():
    start=time.monotonic();item={'at':time.time(),'node':n}
    try:
     with c.cursor() as q:
      q.execute("SELECT pid,application_name,state,wait_event_type,wait_event,extract(epoch from clock_timestamp()-query_start),left(query,200),pg_blocking_pids(pid) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND backend_type='client backend' AND state<>'idle' ORDER BY pid")
      item['activity']=q.fetchall()
      q.execute('SELECT to_jsonb(t) FROM partdist.dtx_coord_tx t ORDER BY dtxid');item['coordinators']=q.fetchall()
      q.execute('SELECT to_jsonb(b) FROM partdist.dtx_coord_branch b ORDER BY dtxid,gid');item['branches']=q.fetchall()
      q.execute('SELECT gid,transaction::text,prepared FROM pg_prepared_xacts ORDER BY gid');item['prepared']=q.fetchall()
    except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary}
    item['sampling_seconds']=time.monotonic()-start
    f.write(json.dumps(item,default=str)+'\n');f.flush();stop.wait(1)
 finally:c.close()
samples={n:conn(n,'sampler') for n in ports};driver=None
log_offsets={n:(root/f'node{n}/server.log').stat().st_size for n in ports}
pool=concurrent.futures.ThreadPoolExecutor(max_workers=3)
futures=[pool.submit(sample,n,c) for n,c in samples.items()]
try:
 driver=conn(1,'driver');r['driver_pid']=driver.get_backend_pid();save()
 for n in ports:
  c=conn(n,'settings')
  try:r.setdefault('settings',{})[n]=sql(c,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT setting FROM pg_settings WHERE name='shardpg.prepare_timeout_ms'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count()")
  finally:c.close()
 assert all(x==[('on','30000',0,0)] for x in r['settings'].values())
 r['transactions']['read']={'started':time.time()};save()
 sql(driver,'BEGIN')
 assert sql(driver,'SELECT count(*) FROM public.r29_witness_probe WHERE id=ANY(ARRAY[1590001,1590003]::bigint[])')==[(0,)]
 actual=sql(driver,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(ARRAY[1510001,1510003]::bigint[]) ORDER BY id')
 expected=[(1510001,256,'5053dda5c781dc2c1e14bf309fce566d'),(1510003,256,'c6c0ba32559689eefa2104dd91c52428')];assert actual==expected
 sql(driver,'COMMIT');r['transactions']['read']['committed']=True;save()
 pairs=sql(driver,"SELECT i,get_shard_id_for_distribution_column('public.r29_witness_probe'::regclass,i::bigint) FROM generate_series(1600001,1600040) i")
 chosen={g:next(i for i,s in pairs if s==g) for g in (102012,102013)};r['chosen']=chosen
 payload={g:''.join(hashlib.sha256(f'r160:{g}:{x}'.encode()).hexdigest() for x in range(4)) for g in chosen}
 r['payload_checksums']={g:hashlib.md5(p.encode()).hexdigest() for g,p in payload.items()}
 r['transactions']['write']={'started':time.time()};save()
 sql(driver,'BEGIN')
 for g,i in chosen.items():
  assert sql(driver,'SELECT count(*) FROM public.r29_witness_probe WHERE id=%s',(i,))==[(0,)]
  sql(driver,'INSERT INTO public.r29_witness_probe(id,payload) VALUES(%s,%s)',(i,payload[g]))
 sql(driver,'COMMIT');r['transactions']['write']['committed']=True;save()
 r['observation_complete']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if driver:driver.close()
 stop.set();pool.shutdown(wait=True)
 for f in futures:f.result()
 for n,start in log_offsets.items():
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:
   f.seek(start);(out/f'node{n}.log').write_bytes(f.read(4*1024*1024))
print(json.dumps({'observation_complete':r.get('observation_complete',False),'evidence':str(out)}))
