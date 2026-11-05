"""Execute production route projection on transaction-local SQL fixtures; no consensus or network safety claim."""
import json,pathlib,socket
import psycopg2
from psycopg2.extras import Json
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/replica-route-apply-r76';out.mkdir(exist_ok=False);r={'scope':__doc__,'cases':[]}
s=pathlib.Path('/source/pg-partdist-src/sql/replica_route.sql').read_text();a=s.index('CREATE OR REPLACE FUNCTION partdist.raft_apply_replica_route');b=s.index('REVOKE ALL ON FUNCTION partdist.raft_apply_replica_route',a)
s=s[a:b].replace('partdist.raft_apply_replica_route','pg_temp.apply_route').replace('partdist.partition_map','pg_temp.route_map').replace('partdist.raft_group_genesis','pg_temp.route_genesis')
c=psycopg2.connect(host='127.0.0.1',port=18732,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=30000')
try:
 with c.cursor() as q:
  q.execute('CREATE TEMP TABLE route_map(partition_id oid PRIMARY KEY,primary_node int,primary_term bigint,secondary_nodes int[],replica_generation bigint DEFAULT 0,replica_config_index bigint DEFAULT 0,replica_config_term bigint DEFAULT 0,replica_primary_term bigint DEFAULT 0,updated_at timestamptz); CREATE TEMP TABLE route_genesis(group_id bigint,generation bigint,state text); INSERT INTO route_map(partition_id,primary_node,primary_term,secondary_nodes) VALUES(100,3,10,\'{}\'); INSERT INTO route_genesis VALUES(100,101,\'allocated\')')
  q.execute(s);q.execute('SELECT partdist.pg_raft_cluster_uuid()');cluster=q.fetchone()[0]
  payload={'cluster_uuid':cluster,'partition_id':100,'primary_node':3,'primary_term':10,'secondary_nodes':[49],'config_generation':101,'config_index':12,'config_term':8}
  def check(label,patch={},error=None):
   p=payload|patch;q.execute('SAVEPOINT route_case')
   item={'label':label,'payload':p};r['cases'].append(item)
   try:q.execute('SELECT pg_temp.apply_route(%s::jsonb,50::bigint,20::bigint)',(Json(p),));item['result']=q.fetchone()[0];assert not error
   except psycopg2.Error as e:item['error']=e.pgcode;assert e.pgcode==error,(label,e);q.execute('ROLLBACK TO SAVEPOINT route_case')
   q.execute('RELEASE SAVEPOINT route_case');q.execute('SELECT primary_node,primary_term,secondary_nodes,replica_generation,replica_config_index,replica_config_term,replica_primary_term FROM route_map');item['route']=q.fetchone();return item['route']
  first=check('first verified configuration');assert first==(3,10,[49],101,12,8,10)
  assert check('same configuration repeat')==first
  assert check('old configuration is no-op',{'config_index':11,'secondary_nodes':[2]})==first
  assert check('same version conflict',{'secondary_nodes':[2]},'XX001')==first
  assert check('old leader term is no-op',{'primary_term':9,'primary_node':2})==first
  check('new term before primary report',{'primary_term':11},'55000')
  for k in payload:
   if k=='secondary_nodes':continue
   check('null '+k,{k:None},'XX001')
  check('null replica',{'secondary_nodes':[None]},'XX001')
  check('duplicate replica',{'secondary_nodes':[49,49]},'XX001')
  check('leader as replica',{'secondary_nodes':[3]},'XX001')
  check('coordinator as replica',{'secondary_nodes':[1]},'XX001')
  check('invalid oid upper bound',{'partition_id':4294967296,'config_generation':4294967297},'XX001')
  check('unallocated group',{'partition_id':101,'config_generation':102},'XX001')
  q.execute('UPDATE route_map SET primary_node=49,primary_term=11,secondary_nodes=ARRAY[3]')
  next_route=check('same configuration new leader',{'primary_node':49,'primary_term':11,'secondary_nodes':[3]});assert next_route==(49,11,[3],101,12,8,11)
  assert check('prior leader repeat remains no-op')==next_route
  assert check('new configuration after election',{'primary_node':49,'primary_term':11,'secondary_nodes':[3,51],'config_index':15,'config_term':11})==(49,11,[3,51],101,15,11,11)
 r['passed']=True;print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:r['error']=repr(e);raise
finally:c.rollback();c.close();(out/'result.json').write_text(json.dumps(r,indent=2))
