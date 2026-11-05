"""Run the public fixed metadata phase after genuine control learner/JOINT/FINAL; test exact repeat without touching shard data."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/control-join49-r73/result.json').read_text())['passed']
out=root/'evidence/metadata-projection-r74';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def query(n,s,args=()):
 item={'node':n,'sql':s,'args':args};r['calls'].append(item);save()
 c=psycopg2.connect(host='127.0.0.1',port={1:18732,2:18733,3:18734,49:18749}[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=180000 -c lock_timeout=3000',application_name='r74-metadata-projection');c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:c.close();save()
try:
 for n in [1,2,3,49]:query(n,'BEGIN; SET LOCAL citus.enable_ddl_propagation=off; '+pathlib.Path('/source/pg-partdist-src/sql/node_metadata_sync.sql').read_text()+'\nCOMMIT;')
 r['before']={n:query(n,'SELECT partdist.node_metadata_observation()')[0][0] for n in (1,2,3,49)}
 cmd="SELECT * FROM shardpg.sync_node_metadata('127.0.0.1',18749)"
 r['first']=query(1,cmd);assert r['first'][-1][0]=='metadata_verified';save()
 r['after_first']={n:query(n,'SELECT partdist.node_metadata_observation()')[0][0] for n in (1,2,3,49)}
 for n in [1,2,3,49]:
  assert r['after_first'][n]['nodes']==r['after_first'][1]['nodes'] and r['after_first'][n]['shards']==r['after_first'][1]['shards']
 r['repeat']=query(1,cmd);assert r['repeat']==r['first']
 r['after_repeat']={n:query(n,'SELECT partdist.node_metadata_observation()')[0][0] for n in (1,2,3,49)}
 assert r['after_first']==r['after_repeat']
 assert all(v['vacu']=='on' and v['prepared']==0 for v in r['after_repeat'].values())
 r['operation']=query(1,'SELECT operation_key,confirmed_stage,attempted_stage,outcome,evidence FROM partdist.scale_operation WHERE operation_key=%s',(r['first'][-1][1]['operation_key'],));assert r['operation'][0][1]=='citus_registered' and r['operation'][0][3]=='confirmed'
 r['node_map']={n:query(n,'SELECT node_id,hostname,port,status FROM partdist.node_map WHERE node_id=49') for n in [1,2,3,49]};assert all(v==[(49,'127.0.0.1',18749,'active')] for v in r['node_map'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in [1,2,3,49]:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-120000:])
 raise
