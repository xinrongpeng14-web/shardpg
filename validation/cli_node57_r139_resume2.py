"""Actual CLI addition and guarded removal on prepared nondefault node57.
Reuse its immutable preexisting node identity; do not fabricate registrations,
change peers, alter votes or delete replicas/files. Every command is recorded.
"""
import hashlib,json,os,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/remove-node-protocol-r135/result.json').read_text())['passed']
assert json.loads((root/'evidence/upgrade-node-name-r139/result.json').read_text())['passed']
assert json.loads((root/'evidence/outcome-history-r138/result.json').read_text())['passed']
assert json.loads((root/'evidence/cli-node57-r139/result.json').read_text())['commands'][-1]['code']==1
assert json.loads((root/'evidence/install-removal-retry-r139/result.json').read_text())['passed']
out=root/'evidence/cli-node57-r139-resume2';out.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
r={'scope':__doc__,'calls':[],'commands':[],'installed':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql_once(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=20,
   options='-c statement_timeout=120000 -c lock_timeout=2000',application_name='r139-removal-observer');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary or str(e),'detail':e.diag.message_detail};raise
 finally:
  if c:c.close()
  x['seconds']=time.time()-x['at'];save()
def sql(n,s,args=()):
 deadline=time.monotonic()+600
 while True:
  try:return sql_once(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in ('55P03','57014') or time.monotonic()>deadline:raise
  time.sleep(3)
def cli(label,action,check=False):
 cmd=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py','--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres',
  '--psql','/work/pg-install/bin/psql','--timeout','600','--connect-timeout','20',action,'--host','127.0.0.1','--port','18757']
 if action=='add-node':cmd+=['--node-name','edge57']
 if check:cmd+=['--check']
 x={'label':label,'command':cmd,'at':time.time()};r['commands'].append(x);save()
 p=subprocess.run(cmd,env=dict(os.environ,PGPASSFILE=str(root/'pgpass')),capture_output=True,text=True,timeout=660)
 (out/(label+'.log')).write_text(p.stdout+p.stderr);x['seconds']=time.time()-x['at'];x['code']=p.returncode;save()
 assert p.returncode==0,(label,p.returncode)
 print(label,'PASS',flush=True)
try:
 r['operation_before']=sql(1,"SELECT to_jsonb(o) FROM partdist.scale_operation o WHERE operation_kind='remove_node' AND target_node=57")[0][0]
 r['target_seal']=sql(57,'SELECT partdist.pg_raft_node_retirement_status()')[0][0]
 r['observations']={}
 for n in (1,2,3,51):
  r['observations'][n]={'control':sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0],
   'identity':sql(n,'SELECT partdist.pg_raft_registered_node_identity(57)')[0][0],
   'request':sql(n,"SELECT partdist.pg_raft_control_membership_request_status('ef6dfc6e-c9a2-4d92-b928-2ddfe41a2d1d')")[0][0]};save()
 r['precheck']=sql(1,"SELECT * FROM shardpg.remove_node_check('127.0.0.1',18757)")
 assert all(row[1] for row in r['precheck']),r['precheck']
 cli('remove-original-retry','remove-node')
 r['removed']=sql(1,"SELECT to_jsonb(o) FROM partdist.scale_operation o WHERE operation_kind='remove_node' AND target_node=57")[0][0]
 assert r['removed']['confirmed_stage']=='complete'
 assert r['removed']['operation_key']==r['operation_before']['operation_key'] and r['removed']['created_at']==r['operation_before']['created_at']
 r['survivors']={}
 for n in (1,2,3,51):
  m=sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0];identity=sql(n,'SELECT partdist.pg_raft_registered_node_identity(57)')[0][0]
  assert m['phase']=='stable' and m['committed_voters']==[1,2,3,51] and identity['state']=='retired'
  assert sql(n,"SELECT (SELECT count(*) FROM partdist.node_map WHERE node_id=57),(SELECT count(*) FROM pg_dist_node WHERE nodename='127.0.0.1' AND nodeport=18757),(SELECT count(*) FROM partdist.partition_map WHERE primary_node=57 OR 57=ANY(secondary_nodes)),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)")==[(0,0,0,0,0,0)]
  r['survivors'][n]={'control':m,'identity':identity};save()
 r['seal']=sql(57,'SELECT partdist.pg_raft_node_retirement_status()')[0][0];assert r['seal']['state']=='retired'
 cli('remove-repeat','remove-node')
 r['passed']=True;save()

except BaseException as e:r['error']=repr(e);save();raise
finally:
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-160000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
