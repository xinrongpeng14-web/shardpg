"""Execute the actual Citus placement UPDATE extracted from raft_apply.c against transaction-local fixtures. Tests address+port mapping, not a multi-host migration."""
import json,pathlib,re,socket
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/route-endpoint-sql-r75';out.mkdir(exist_ok=False);r={'scope':__doc__,'cases':[]}
s=pathlib.Path('/source/pg-raft-src/src/raft_apply.c').read_text();a=s.index('"UPDATE pg_dist_placement p SET groupid');b=s.index('primary_node, partition_id);',a)
statement=''.join(json.loads(v) for v in re.findall(r'"(?:\\.|[^"\\])*"',s[a:b]));r['production_sql']=statement
statement=statement.replace('partdist.node_map','pg_temp.endpoint_map').replace('pg_dist_placement','pg_temp.endpoint_placements').replace('pg_dist_node','pg_temp.endpoint_nodes')
c=psycopg2.connect(host='127.0.0.1',port=18732,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=30000')
try:
 with c.cursor() as q:
  q.execute('CREATE TEMP TABLE endpoint_map(node_id int,hostname text,port int); CREATE TEMP TABLE endpoint_nodes(groupid int,nodename text,nodeport int,noderole text,isactive boolean); CREATE TEMP TABLE endpoint_placements(shardid bigint,groupid int)')
  q.execute("INSERT INTO endpoint_nodes VALUES(100,'host-a',5432,'primary',true),(200,'host-b',5432,'primary',true); INSERT INTO endpoint_map VALUES(2,'host-b',5432); INSERT INTO endpoint_placements VALUES(901,100)")
  def check(label,expected):
   q.execute(statement%(2,901));changed=q.rowcount;q.execute('SELECT groupid FROM endpoint_placements ORDER BY groupid');observed=q.fetchall();r['cases'].append({'label':label,'changed':changed,'result':observed});assert observed==expected,(label,observed)
  check('same port different host selects host-b',[(200,)])
  check('exact repeat changes no row',[(200,)]);assert r['cases'][-1]['changed']==0
  q.execute("UPDATE endpoint_map SET hostname='host-a'");check('same port reverse endpoint selects host-a',[(100,)])
  q.execute("UPDATE endpoint_map SET hostname='host-b'; UPDATE endpoint_nodes SET isactive=false WHERE nodename='host-b'");check('inactive endpoint is not used',[(100,)])
  q.execute("UPDATE endpoint_nodes SET isactive=true; UPDATE endpoint_map SET hostname='unmapped-host'");check('unmapped host cannot match by port',[(100,)])
  q.execute("UPDATE endpoint_map SET hostname='host-b'; INSERT INTO endpoint_placements VALUES(901,300)");check('multiple placements preserved',[(100,),(300,)])
 r['passed']=True;print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:r['error']=repr(e);raise
finally:
 c.rollback();c.close();(out/'result.json').write_text(json.dumps(r,indent=2))
