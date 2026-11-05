"""Install only bounded removal FINAL-application waiting in the dedicated
fixture. Do not install the unbuilt outcome-history changes or restart nodes.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/removal-final-observation-r135/result.json').read_text())['observation_complete']
assert json.loads((root/'evidence/remove-node-protocol-r134-r2/result.json').read_text()).get('error')
out=root/'evidence/install-removal-wait-r135';out.mkdir(exist_ok=False)
body=pathlib.Path('/source/pg-partdist-src/sql/node_removal.sql').read_text()
r={'scope':__doc__,'sha256':hashlib.sha256(body.encode()).hexdigest(),'calls':[],'installed':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
try:
 for n,port in ((1,18732),(2,18733),(3,18734),(47,18747),(49,18749),(51,18751),(57,18757)):
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),
   connect_timeout=20,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r135-removal-wait-install');c.autocommit=True
  try:
   with c.cursor() as q:
    q.execute("SELECT pid FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active' AND (application_name IN ('shardpgctl','r134-real-node-removal') OR query LIKE 'SELECT * FROM shardpg.remove_node(%%')")
    assert not q.fetchall(),'original removal remains active'
    x={'node':n,'module':'node_removal','at':time.time()};r['calls'].append(x);save()
    q.execute('BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+body+'\nCOMMIT;')
    x['seconds']=time.time()-x['at'];r['installed'].append(n);save()
  finally:c.close()
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
