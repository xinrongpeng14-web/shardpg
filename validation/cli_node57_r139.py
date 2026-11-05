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
assert json.loads((root/'evidence/cli-node57-r136/result.json').read_text())['commands'][0]['code']==1
out=root/'evidence/cli-node57-r139';out.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
r={'scope':__doc__,'calls':[],'commands':[],'installed':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=20,
   options='-c statement_timeout=120000 -c lock_timeout=2000',application_name='r139-cli-lifecycle');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary or str(e),'detail':e.diag.message_detail};raise
 finally:
  if c:c.close()
  x['seconds']=time.time()-x['at'];save()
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
 r['identity_before']=sql(57,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
 assert r['identity_before']['state']=='active' and r['identity_before']['node_id']==57
 r['control_before']=sql(1,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
 assert r['control_before']['committed_voters']==[1,2,3,51,57]
 r['original_join']=sql(1,"SELECT to_jsonb(o) FROM partdist.scale_operation o WHERE operation_kind='add_node' AND target_node=57")[0][0]
 assert r['original_join']['confirmed_stage']=='complete'
 assert sql(57,'SELECT partdist.node_retirement_storage_status()')[0][0]['idle']
 # Rejected forms must not append an autonomous control proposal.
 r['boundary_rejections']=[]
 for bad in (
  "SELECT shardpg.set_node_name('127.0.0.1',18757,'edge57')",
  "SELECT * FROM shardpg.set_node_name('127.0.0.1',18757,upper('edge57'))",
  "SELECT * FROM shardpg.set_node_name('127.0.0.1',18757,'edge57'); SELECT 1",
  "BEGIN; SELECT * FROM shardpg.set_node_name('127.0.0.1',18757,'edge57'); COMMIT",
  "WITH x AS MATERIALIZED (SELECT * FROM shardpg.set_node_name('127.0.0.1',18757,'edge57')) SELECT * FROM x",
  "SELECT * FROM shardpg.set_node_name('127.0.0.1',18757,'edge57') WHERE true"):
  try:sql(1,bad);raise AssertionError('unsafe management call accepted')
  except psycopg2.Error as e:assert e.pgcode=='25001';r['boundary_rejections'].append(bad);save()
 cli('add-precheck','add-node',True)
 cli('add','add-node')
 r['joined']=sql(1,"SELECT to_jsonb(o) FROM partdist.scale_operation o WHERE operation_kind='add_node' AND target_node=57")[0][0]
 assert r['joined']['confirmed_stage']=='complete'
 assert r['joined']['operation_key']==r['original_join']['operation_key'] and r['joined']['created_at']==r['original_join']['created_at']
 assert sql(1,'SELECT partdist.pg_raft_membership_status(0)')[0][0]['config_index']==r['control_before']['config_index']
 for n in (1,2,3,51,57):
  assert sql(n,'SELECT display_name FROM partdist.node_map WHERE node_id=57')==[('edge57',)]
  m=sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
  assert m['phase']=='stable' and m['committed_voters']==[1,2,3,51,57],m
 cli('add-repeat','add-node')
 assert sql(57,'SELECT partdist.pg_raft_node_identity_status()')[0][0]==r['identity_before']
 cli('remove-precheck','remove-node',True)
 cli('remove','remove-node')
 r['removed']=sql(1,"SELECT to_jsonb(o) FROM partdist.scale_operation o WHERE operation_kind='remove_node' AND target_node=57")[0][0]
 assert r['removed']['confirmed_stage']=='complete'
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
