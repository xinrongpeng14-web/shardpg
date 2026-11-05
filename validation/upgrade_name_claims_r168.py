"""Install exact durable-name claim/removal guards after original CLI recovery.
Only fixed function definitions change, with local Citus DDL propagation off.
No intent, membership, routing or application row is repaired or manufactured.
"""
import hashlib,json,pathlib,re,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/admit-fault-target-r168-resume/result.json').read_text())['passed']
out=root/'evidence/upgrade-name-claims-r168';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'installed_nodes':[],'definitions':{}}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
full=pathlib.Path('/source/pg-partdist-src/sql/pg_partdist--1.0.sql').read_text();definitions=[]
for module,n in [('scale_operations','shardpg.set_node_name'),('node_removal','shardpg.remove_node_check'),('node_removal','shardpg.remove_node')]:
 source=pathlib.Path('/source/pg-partdist-src/sql/'+module+'.sql').read_text()
 d=re.search(r'CREATE OR REPLACE FUNCTION '+re.escape(n)+r'\(.*?END \$fn\$;',source,re.S).group()
 assert d in full;definitions.append(d);r['definitions'][n]=hashlib.sha256(d.encode()).hexdigest()
save()
try:
 for n,p in ((1,18732),(2,18733),(3,18734),(47,18747),(51,18751)):
  c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r168-name-definition');c.autocommit=True
  x={'node':n,'at':time.time()};r['calls'].append(x);save()
  try:
   with c.cursor() as q:
    q.execute('BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+'\n'.join(definitions)+'\nCOMMIT;')
    for fn,fragment in [('shardpg.set_node_name(text,integer,text)','reserved by another node pending request'),('shardpg.remove_node_check(text,integer)','unfinished_name_request'),('shardpg.remove_node(text,integer)','waiting for the original display-name request')]:
     q.execute('SELECT pg_get_functiondef(%s::regprocedure)',(fn,));assert fragment in q.fetchone()[0]
    q.execute("SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count()")
    x['state']=q.fetchone();assert x['state']==('on',0,0)
   r['installed_nodes'].append(n)
  except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary};raise
  finally:c.close();x['seconds']=time.time()-x['at'];save()
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
