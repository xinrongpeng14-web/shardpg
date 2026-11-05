"""Exercise actual PostgreSQL parser/transaction guards and metadata observations, before control join of node49."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/metadata-guard-r73';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def query(n,s,args=(),auto=True):
 item={'node':n,'sql':s,'args':args};r['calls'].append(item);save()
 c=psycopg2.connect(host='127.0.0.1',port={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=10,options='-c statement_timeout=120000 -c lock_timeout=2000');c.autocommit=auto
 try:
  with c.cursor() as q:
   q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'hint':e.diag.message_hint,'detail':e.diag.message_detail};raise
 finally:c.close();save()
def reject(n,s,code,auto=True):
 try:query(n,s,auto=auto)
 except psycopg2.Error as e:assert e.pgcode==code,(e.pgcode,e);return
 raise AssertionError('invalid management query accepted')
try:
 # Preserve the first real SQL incompatibility before installing its fix.
 reject(1,'SELECT partdist.node_metadata_observation()','0A000')
 for n in [1,2,3,47,49,51,57]:
  query(n,'BEGIN; SET LOCAL citus.enable_ddl_propagation=off; '+pathlib.Path('/source/pg-partdist-src/sql/node_metadata_sync.sql').read_text()+'\nCOMMIT;')
 r['observations']={n:query(n,'SELECT partdist.node_metadata_observation()')[0][0] for n in (1,2,3,49)}
 r['identity']=query(1,'SELECT partdist.pg_raft_registered_node_identity(49)')[0][0];assert r['identity']['state']=='active'
 assert r['identity']['incarnation']==r['observations'][49]['identity']['incarnation']
 assert query(1,'SELECT partdist.pg_raft_registered_node_identity(65000)')[0][0] is None
 top="SELECT * FROM shardpg.sync_node_metadata('127.0.0.1',18749)"
 reject(1,top,'25001',False)
 reject(1,"SELECT * FROM shardpg.sync_node_metadata(lower('127.0.0.1'),18749)",'25001')
 reject(1,top+'; SELECT 1','25001')
 reject(2,top,'55000')
 # Target is ACTIVE but is not currently a control voter: no metadata writes.
 reject(1,top,'55000')
 internal="SELECT partdist.node_metadata_command('bogus','127.0.0.1',18749,'{}','postgres','postgres')"
 reject(1,internal,'22023')
 reject(1,internal,'25001',False)
 reject(1,'SELECT coalesce('+internal[len('SELECT '):]+",'x')",'25001')
 reject(1,internal+'; SELECT 1','25001')
 r['after']=query(1,'SELECT partdist.node_metadata_observation()')[0][0];assert r['after']['nodes']==r['observations'][1]['nodes']
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:r['error']=repr(e);save();raise
