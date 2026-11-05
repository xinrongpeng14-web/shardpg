"""Read-only diagnosis of the first real clean-follower proof mismatch.
No business, membership, warning, baseline or transaction-state edits.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r152/result.json').read_text())['passed']
out=root/'evidence/observe-physical-mismatch-r153';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'observations':{}}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
try:
 for n,port in ((3,18734),(51,18751)):
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=30,options='-c statement_timeout=300000 -c lock_timeout=2000',application_name='r153-physical-diagnosis');c.autocommit=True
  try:
   for g in (102012,102013):
    deadline=time.monotonic()+600
    while True:
     x={'node':n,'group':g,'sql':'SELECT partdist.handover_peer_observation(%s)','at':time.time()};r['calls'].append(x);save()
     try:
      with c.cursor() as q:q.execute(x['sql'],(g,));x['result']=q.fetchone()[0]
      r['observations'][f'{n}:{g}']=x['result'];break
     except psycopg2.Error as e:
      x['error']={'code':e.pgcode,'message':str(e)}
      if e.pgcode not in ('55000','55P03','57014') or time.monotonic()>deadline:raise
      time.sleep(5)
     finally:x['seconds']=time.time()-x['at'];save()
   with c.cursor() as q:
    q.execute('SELECT global_shard_id,local_oid,partdist.replay_mapping_status(local_oid) FROM partdist.shard_identity WHERE global_shard_id IN (102012,102013) ORDER BY 1')
    r.setdefault('mappings',{})[n]=q.fetchall();save()
  finally:c.close()
 for g in (102012,102013):
  a=r['observations'][f'3:{g}'];b=r['observations'][f'51:{g}']
  r.setdefault('differences',{})[g]={k:[a[k],b[k]] for k in ('fingerprint','schema','checkpoint','warning') if a[k]!=b[k]}
 r['observation_complete']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 for n in (3,51):
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-160000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'observation_complete':r.get('observation_complete',False),'evidence':str(out)}))
