"""Install the matching projection function only, in the named disposable fixture."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'upgrade-identity-projection-r37';out.mkdir(exist_ok=True)
s=pathlib.Path('/source/pg-raft-src/sql/node_identity.sql').read_text();s=s[s.index('CREATE OR REPLACE FUNCTION partdist.raft_apply_node_identity'):]
prior=json.loads((out/'result.json').read_text()) if (out/'result.json').exists() else {}
r={'prior_attempt':prior,'scope':'install projection code; no data repair, no change of voter sets','nodes':{}}
for n,port in {1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}.items():
 log=root/f'node{n}'/'server.log';evidence=out/f'before-node{n}.log'
 if not evidence.exists():evidence.write_bytes(log.read_bytes()[-50000:])
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=15);c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute('SET statement_timeout=45000');q.execute('SET shardpg.first_shard_coordinator=off');q.execute('SET citus.enable_ddl_propagation=off');q.execute(s)
   q.execute('RESET shardpg.first_shard_coordinator');q.execute("SELECT current_setting('shardpg.first_shard_coordinator')");assert q.fetchone()==('on',)
  r['nodes'][n]='installed';(out/'result.json').write_text(json.dumps(r,indent=2))
 finally:c.close()
r['passed']=True;(out/'result.json').write_text(json.dumps(r,indent=2));print(json.dumps(r))
