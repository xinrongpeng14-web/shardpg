"""Upgrade SQL in the sole disposable fixture and observe automatic VACU
ABORT of the original failed read 81922. No manual decision, metadata deletion,
business replay, membership change or PostgreSQL restart is performed.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/business-vacu-r129/result.json').read_text())
assert old['committed'] and old.get('error') and not old.get('passed')
out=root/'evidence/rejected-transaction-r132';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'source_hashes':{},'installed':{}}
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=(),label=None):
 item={'node':n,'sql':None if label else s,'label':label,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),
    connect_timeout=20,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r132-rejected-recovery');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary or str(e),'detail':e.diag.message_detail};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
def inventory(n):
 return sql(n,"SELECT (SELECT coalesce(jsonb_agg(to_jsonb(t)),'[]') FROM partdist.dtx_coord_tx t),"
  "(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),current_setting('shardpg.first_shard_coordinator')")[0]
try:
 r['before']={n:inventory(n) for n in ports}
 assert any(t['dtxid']==81922 and t['phase']=='OPEN' for t in r['before'][3][0])
 r['negative_votes']=sql(3,'SELECT to_jsonb(b) FROM partdist.dtx_coord_branch b WHERE dtxid=81922 ORDER BY gid')
 assert len(r['negative_votes'])==2 and all(b[0]['vote'] is False for b in r['negative_votes'])
 for n in ports:
  active=sql(n,"SELECT pid,application_name,left(query,200) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active' AND (application_name='shardpgctl' OR application_name LIKE 'r129-real-vacu%%' OR query LIKE 'SELECT * FROM shardpg.%%replica_move(%%' OR query LIKE 'SELECT partdist.pg_raft_group_verify_replicas(%%')")
  assert not active,('another acceptance runner is still active',n,active)
  for name in ('node_admission','node_retirement','node_removal'):
   body=pathlib.Path('/source/pg-partdist-src/sql/'+name+'.sql').read_text()
   r['source_hashes'][name]=hashlib.sha256(body.encode()).hexdigest()
   sql(n,'BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+body+'\nCOMMIT;',label=name)
   r['installed'].setdefault(n,[]).append(name);save()
 r['blocked_preflight']=sql(3,'SELECT partdist.node_admission_observation()')[0][0]
 assert r['blocked_preflight']['coordinator_pending']>0
 try:sql(3,'SELECT partdist.node_admission_check_observation(%s::jsonb,%s::jsonb,%s)',(json.dumps(r['blocked_preflight']),json.dumps(r['blocked_preflight']),'original rejected read'))
 except psycopg2.Error as e:assert e.pgcode=='55000' and 'unresolved transactions' in str(e)
 else:raise AssertionError('preflight ignored explicit coordinator registration')
 # Install coordinator 3 last so the original rejection stays observable
 # until all participant endpoints and diagnostics have compatible SQL.
 for n in (1,2,47,49,51,57,3):
  name='first_shard_coordinator';body=pathlib.Path('/source/pg-partdist-src/sql/'+name+'.sql').read_text()
  r['source_hashes'][name]=hashlib.sha256(body.encode()).hexdigest()
  sql(n,'BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+body+'\nCOMMIT;',label=name)
  r['installed'][n].append(name);save()
 deadline=time.monotonic()+600
 while True:
  r['after']={n:inventory(n) for n in (1,3,51)}
  if not any(t['dtxid']==81922 for row in r['after'].values() for t in row[0]):break
  assert time.monotonic()<deadline,'original rejected transaction did not automatically finish'
  time.sleep(5)
 r['route_after']=sql(1,'SELECT * FROM partdist.dtx_route WHERE gxid=81922');assert not r['route_after']
 r['durable_aborts']={}
 for n in (3,51):
  oid,bound=sql(n,'SELECT local_oid,partdist.pg_raft_group_committed_plsn(102012) FROM partdist.shard_identity WHERE global_shard_id=102012')[0]
  rows=sql(n,'SELECT g,d.* FROM generate_series(1,%s) g CROSS JOIN LATERAL partdist.partwal_read_dtx_record(%s::oid,g) d WHERE d.dtxid=81922 ORDER BY g',(bound,oid))
  r['durable_aborts'][n]=rows
  assert any(row[1]==2 and row[5]==2 and row[6]==[102012,102013] for row in rows),rows
  assert not any(row[1]==6 or (row[1]==2 and row[5]==1) for row in rows)
 r['preflight_after']=sql(3,'SELECT partdist.node_admission_observation()')[0][0]
 assert r['preflight_after']['coordinator_pending']==0
 assert all(row[1:]==(0,0,'on') for row in r['after'].values())
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 for n in (1,3,51):
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-400000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
