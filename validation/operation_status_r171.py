"""Install and exercise real read-only operation status in the one fixture.
No invented operation rows, request UUIDs, memberships or completion receipts.
The actual in-progress migration is observed under a read-only SQL transaction.
"""
import hashlib,json,os,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/operation-status-r171';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'commands':[]};ports={1:18732,2:18733,3:18734,47:18747,51:18751}
key='move:4:0:51:47';missing='r171-no-such-original-management-request'
block=pathlib.Path('/source/pg-partdist-src/sql/scale_operation_status.sql').read_text()
for name in ('scale_operations.sql','pg_partdist--1.0.sql'):
 assert block in pathlib.Path('/source/pg-partdist-src/sql',name).read_text()
r['definition_sha256']=hashlib.sha256(block.encode()).hexdigest()
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def connect(n):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',
  passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=30000 -c lock_timeout=2000',
  application_name='r171-operation-status');c.autocommit=True;return c
def sql(c,n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  with c.cursor() as q:
   q.execute(s,args) if args else q.execute(s)
   x['rows']=q.fetchall() if q.description else None
   return x['rows']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'hint':e.diag.message_hint};raise
 finally:x['seconds']=time.time()-x['at'];save()
def denied(c,n):
 try:sql(c,n,'SELECT partdist.scale_operation_status(%s)',(key,))
 except psycopg2.Error as e:assert e.pgcode=='42501';return
 raise AssertionError('wrong role was allowed')
def command(port,operation,label,code):
 cmd=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py',
  '--coordinator-host','127.0.0.1','--coordinator-port',str(port),'--user','postgres',
  '--psql','/work/pg-install/bin/psql','--timeout','60','--connect-timeout','20',
  'operation-status','--operation-key',operation]
 x={'command':cmd,'label':label,'at':time.time()};r['commands'].append(x);save()
 p=subprocess.run(cmd,env=dict(os.environ,PGPASSFILE=str(root/'pgpass'),
  PGOPTIONS='-c default_transaction_read_only=on'),capture_output=True,text=True,timeout=80)
 (out/(label+'.log')).write_text(p.stdout+p.stderr)
 x['code']=p.returncode;x['seconds']=time.time()-x['at'];save();assert p.returncode==code
 return p
try:
 for n in ports:
  c=connect(n)
  try:
   sql(c,n,'BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+block+'\nCOMMIT;')
   assert sql(c,n,"SELECT current_setting('shardpg.first_shard_coordinator')")==[('on',)]
  finally:c.close()
 c=connect(1)
 try:
  sql(c,1,'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY')
  old=sql(c,1,'SELECT to_jsonb(o) FROM partdist.scale_operation o WHERE operation_key=%s',(key,))[0][0]
  answer=sql(c,1,'SELECT partdist.scale_operation_status(%s)',(key,))[0][0]
  assert answer['operation']==old and answer['state']=='recorded'
  assert answer['scope']=='coordinator_management_journal'
  assert not answer['source_cleanup_authorized'] and not answer['current_consensus_checked']
  changes=sql(c,1,'SELECT to_jsonb(c) FROM partdist.scale_operation_change c WHERE operation_key=%s ORDER BY group_id,change_action',(key,))
  assert answer['changes']==[row[0] for row in changes]
  assert 0<len(answer['recent_events'])<=20
  assert [x['event_id'] for x in answer['recent_events']]==sorted([x['event_id'] for x in answer['recent_events']],reverse=True)
  assert sql(c,1,'SELECT to_jsonb(o) FROM partdist.scale_operation o WHERE operation_key=%s',(key,))[0][0]==old
  absent=sql(c,1,'SELECT partdist.scale_operation_status(%s)',(missing,))[0][0]
  assert absent['state']=='not_observed' and absent['operation'] is None
  assert sql(c,1,'SELECT count(*) FROM partdist.scale_operation WHERE operation_key=%s',(missing,))==[(0,)]
  sql(c,1,'ROLLBACK')
  sql(c,1,'SET ROLE pg_read_all_data');denied(c,1);sql(c,1,'RESET ROLE')
 finally:c.close()
 c=connect(3)
 try:denied(c,3)
 finally:c.close()
 p=command(18732,key,'original-in-progress',0)
 value=json.loads(p.stdout.splitlines()[0]);assert value['operation_key']==key and value['state']=='recorded'
 p=command(18732,missing,'unobserved-key',2)
 assert json.loads(p.stdout.splitlines()[0])['state']=='not_observed'
 command(18734,key,'wrong-management-role',1)
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
