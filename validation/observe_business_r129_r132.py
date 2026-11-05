"""Capture the acknowledged r129 COMMIT followed by a refused read.
Read original state and decisions; do not reinsert, commit/abort prepared,
reset cursors, clear warnings, or change membership to obtain a result.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/business-vacu-r129/result.json').read_text())
assert old.get('committed') and old.get('error') and not old.get('passed')
out=root/'evidence/observe-business-r129-r132';out.mkdir(exist_ok=False)
r={'scope':__doc__,'driver_pid':old['driver_pid'],'calls':[],'nodes':{}}
ports={1:18732,3:18734,51:18751};connections={}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save()
 try:
  c=connections.get(n)
  if c is None or c.closed:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),
    connect_timeout=20,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r132-business-outcome-observer')
   c.autocommit=True;connections[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary or str(e),'detail':e.diag.message_detail};return None
 finally:item['seconds']=time.time()-item['at'];save()
try:
 r['route']=sql(1,'SELECT gxid,coord_gsid FROM partdist.dtx_route ORDER BY gxid DESC LIMIT 5')
 for n in ports:
  d=r['nodes'][n]={}
  d['prepared']=sql(n,'SELECT gid FROM pg_prepared_xacts ORDER BY gid')
  d['pending']=sql(n,'SELECT partdist.dtx_pending_count()')
  for table in ('dtx_participant','dtx_decision','dtx_commit_decided','dtx_coord_tx','dtx_coord_branch'):
   d[table]=sql(n,f'SELECT to_jsonb(d) FROM (SELECT * FROM partdist.{table} ORDER BY dtxid DESC LIMIT 6) d')
  if n==1:continue
  d['groups']={}
  for group in (102012,102013):
   g=d['groups'][group]={}
   state=sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(group,))
   if state is None:continue
   g['membership']=state[0][0]
   oid=sql(n,'SELECT local_oid FROM partdist.shard_identity WHERE global_shard_id=%s',(group,))[0][0]
   bound=sql(n,'SELECT partdist.pg_raft_group_committed_plsn(%s)',(group,))[0][0]
   g['local_oid']=oid;g['committed_plsn']=bound
   g['recent_decisions']=sql(n,'SELECT g,d.* FROM generate_series(1,%s) g CROSS JOIN LATERAL partdist.partwal_read_dtx_record(%s::oid,g) d WHERE d.dtxid>77827 ORDER BY g',(bound,oid))
   if g['membership']['role']=='leader':
    g['business_rows']=sql(n,f'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_{group} WHERE id=%s',(old['chosen'][str(group)],))
   save()
 r['observation_complete']=True;save()
finally:
 for c in connections.values():c.close()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-400000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'observation_complete':r.get('observation_complete',False),'evidence':str(out)}))
