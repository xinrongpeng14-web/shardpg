"""Real versioned route publication after data FINAL198; exact retry, projections, Citus placement and VACU flags. No source cleanup."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-local-capture-r77/result.json').read_text())['passed']
out=root/'evidence/replica-route-live-r77';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]};ports={1:18732,2:18733,3:18734,49:18749}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def query(n,s,args=(),auto=True):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r77-replica-route');c.autocommit=auto
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
try:
 r['before']={n:query(n,'SELECT primary_node,secondary_nodes,primary_term,replica_generation,replica_config_index,replica_config_term FROM partdist.partition_map WHERE partition_id=102012') for n in ports}
 cmd='SELECT * FROM shardpg.sync_replica_route(102012)'
 try:query(1,cmd,auto=False);raise AssertionError('explicit transaction accepted')
 except psycopg2.Error as e:assert e.pgcode=='25001'
 r['first']=query(1,cmd);assert r['first'][0][0]=='replica_route_verified';payload=r['first'][0][1]['route'];assert payload['config_index']==198 and sorted(payload['secondary_nodes']+[payload['primary_node']])==[3,49];assert not r['first'][0][1]['source_cleanup_allowed']
 r['repeat']=query(1,cmd);assert r['repeat']==r['first']
 r['routes']={n:query(n,'SELECT primary_node,secondary_nodes,primary_term,replica_generation,replica_config_index,replica_config_term,replica_primary_term FROM partdist.partition_map WHERE partition_id=102012') for n in ports}
 assert all(v==r['routes'][1] for v in r['routes'].values())
 r['citus']={n:query(n,"SELECT p.shardid,n.nodename,n.nodeport,p.shardstate FROM pg_dist_placement p JOIN pg_dist_node n USING(groupid) WHERE p.shardid=102012 AND n.noderole='primary'") for n in ports}
 assert all(v==[(102012,'127.0.0.1',ports[payload['primary_node']],1)] for v in r['citus'].values())
 r['journal']=query(1,"SELECT operation_key,journal_index,applied,evidence FROM partdist.control_proposal_intent WHERE operation_key=%s",(r['first'][0][1]['operation_key'],));assert r['journal'][0][1]==r['first'][0][1]['control_index'] and r['journal'][0][2]
 r['vacu_prepared']={n:query(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports};assert all(v==('on',0) for v in r['vacu_prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-150000:])
 raise
