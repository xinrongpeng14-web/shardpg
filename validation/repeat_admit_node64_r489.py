"""Verify metadata and repeat the exact successful node64 admission request.
This is an idempotence check on the original operation, not a fresh identity.
"""
import json,os,pathlib,socket,subprocess,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/resume-admit-node64-r479/result.json').read_text());assert prior['passed'] and prior['request_returned'] and prior['returncode']==0
assert json.loads((root/'evidence/install-admission-r486/result.json').read_text())['passed']
previous=json.loads((root/'evidence/repeat-admit-node64-r487/result.json').read_text());assert previous['repeat_returned'] and previous['returncode']!=0
quorum=json.loads((root/'evidence/observe-quorum-r488/result.json').read_text());assert quorum['complete'] and len(quorum['samples'])==6
assert all(x.get('rows') and x['rows'][0][0:4]==[True,'leader',393,1] for x in quorum['samples'])
out=root/'evidence/repeat-admit-node64-r489';out.mkdir(exist_ok=False)
r={'scope':__doc__,'operation_key':prior['operation_key'],'repeat_started':False,'repeat_returned':False,'observations':{}}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str));p.replace(out/'result.json')
def sql(node,port,stmt):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=60000 -c lock_timeout=2000',application_name='r489-check-idempotence')
 try:
  with c.cursor() as q:q.execute(stmt);return q.fetchall()
 finally:c.close()
def observe(label):
 rows={}
 for n,p in ((1,18732),(2,18733),(3,18734),(47,18747),(64,18764)):
  m=sql(n,p,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
  identity=sql(n,p,'SELECT partdist.pg_raft_registered_node_identity(64)')[0][0]
  mapping=sql(n,p,"SELECT node_id,hostname,port,status,display_name FROM partdist.node_map WHERE node_id=64")
  citus=sql(n,p,"SELECT nodename,nodeport,isactive,noderole::text FROM pg_dist_node WHERE nodename='127.0.0.1' AND nodeport=18764")
  pending=sql(n,p,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")
  rows[n]={'membership':m,'identity':identity,'node_map':mapping,'citus':citus,'pending':pending};r['observations'][label]=rows;save()
  assert m['phase']=='stable' and m['committed_voters']==[1,2,3,47,64] and not m['learners'],(n,m)
  assert identity['state']=='active' and identity['incarnation']==prior['identity']['incarnation']
  assert mapping==[(64,'127.0.0.1',18764,'active','edge64-legacy')],(n,mapping)
  assert citus==[('127.0.0.1',18764,True,'primary')],(n,citus)
  assert pending==[(0,0,0,'on')],(n,pending)
try:
 save();observe('before_repeat')
 command=prior['commands'][0]
 assert command[-7:]==['add-node','--host','127.0.0.1','--port','18764','--node-name','edge64-legacy']
 r['command']=command;r['repeat_started']=True;save()
 with (out/'repeat.log').open('x') as f:
  p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,env=dict(os.environ,PGPASSFILE=str(root/'pgpass'),PYTHONDONTWRITEBYTECODE='1'),timeout=1800)
 r['repeat_returned']=True;r['returncode']=p.returncode;save()
 assert p.returncode==0,'original request returned nonzero; inspect original state before any further attempt'
 observe('after_repeat');r['passed']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:r['finished']=time.time();save()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
