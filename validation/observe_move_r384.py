"""One metadata observation during the original migration command. No Raft
proposal, business read, recovery command, cancellation or metadata mutation.
Table stages are observations, not independent permission to clean a replica.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/migration-observe-r384';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]};c=None
try:
 c=psycopg2.connect(host='127.0.0.1',port=18732,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=60000 -c lock_timeout=2000',application_name='r384-move-observation');c.autocommit=True
 for s in ["SELECT operation_key,confirmed_stage,attempted_stage,outcome,updated_at FROM partdist.scale_operation WHERE operation_kind='move_replica' AND source_node=51 AND target_node=47 ORDER BY operation_key", "SELECT operation_key,group_id,change_action,change_id FROM partdist.scale_operation_change WHERE operation_key LIKE 'move:4:%:51:47' ORDER BY group_id,change_action", "SELECT partition_id,primary_node,primary_term,secondary_nodes,replica_generation,replica_config_index,replica_config_term FROM partdist.partition_map WHERE partition_id IN (102012,102013) ORDER BY partition_id"]:
  x={'sql':s,'at':time.time()};r['calls'].append(x)
  try:
   with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
  except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
  x['seconds']=time.time()-x['at'];(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
 r['complete']=True
finally:
 if c:c.close()
 (out/'result.json').write_text(json.dumps(r,indent=2,default=str))
print(json.dumps(r,default=str))
