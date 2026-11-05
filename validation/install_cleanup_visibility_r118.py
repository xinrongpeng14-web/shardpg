"""Install only the cleanup policy's exact catalog visibility fix in the fixture.
No data, operation stage, configuration or capability is manually changed.
"""
import hashlib,json,pathlib,socket
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r118/result.json').read_text())['passed']
out=root/'evidence/install-cleanup-visibility-r118';out.mkdir(exist_ok=False)
code=pathlib.Path('/source/pg-partdist-src/sql/replica_move_cleanup.sql').read_text()
a=code.index('CREATE OR REPLACE FUNCTION partdist.replica_cleanup_local_check(')
b=code.index('REVOKE ALL ON FUNCTION partdist.replica_cleanup_local_check(',a)
b=code.index(';',b)+1
code=code[a:b];r={'scope':__doc__,'source_hash':hashlib.sha256(code.encode()).hexdigest(),'nodes':[]}
try:
 for n,p in ((1,18732),(2,18733),(3,18734),(47,18747),(49,18749),(51,18751),(57,18757)):
  c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=10,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r118-cleanup-policy-install')
  try:
   with c.cursor() as q:q.execute('SET LOCAL citus.enable_ddl_propagation=off');q.execute(code)
   c.commit();r['nodes'].append(n)
  finally:c.close()
  (out/'result.json').write_text(json.dumps(r,indent=2))
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:(out/'result.json').write_text(json.dumps(r,indent=2))
print(json.dumps(r))
