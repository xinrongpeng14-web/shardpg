"""Install fixed administrative observation on the one disposable cluster.
No binaries are replaced. No Raft membership, identity or progress is edited.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/cli-node57-r139/result.json').read_text()).get('error')
assert json.loads((root/'evidence/cli-node57-r139-resume/result.json').read_text()).get('error')
out=root/'evidence/install-removal-retry-r139';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
source=pathlib.Path('/source/pg-partdist-src/sql/node_removal.sql').read_text()
functions=[]
for name in ('partdist.node_removal_cluster_observation','shardpg.remove_node_check','shardpg.remove_node'):
 a=source.index('CREATE OR REPLACE FUNCTION '+name+'(');b=source.index('END $fn$;',a)+len('END $fn$;')
 functions.append(source[a:b])
body='BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+'\n'.join(functions)+'\nCOMMIT;'
r['sql_sha256']=hashlib.sha256(body.encode()).hexdigest();(out/'installed.sql').write_text(body)
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
try:
 for n,port in {1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}.items():
  deadline=time.monotonic()+300
  while True:
   item={'node':n,'at':time.time()};r['steps'].append(item);save();c=None
   try:
    c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',
     passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=20,
     options='-c statement_timeout=120000 -c lock_timeout=3000',application_name='r139-removal-sql-install');c.autocommit=True
    with c.cursor() as q:q.execute(body)
    item['installed']=True;break
   except psycopg2.Error as e:
    item['error']={'code':e.pgcode,'message':e.diag.message_primary};save()
    if e.pgcode not in ('55P03','57014') or time.monotonic()>deadline:raise
   finally:
    if c:c.close()
    item['seconds']=time.time()-item['at'];save()
   time.sleep(3)
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
