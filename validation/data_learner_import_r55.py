"""Durable learner RDL and ParWAL import, normal target restart and exact-invitation retry; no baseline/admission claim."""
import hashlib,json,pathlib,socket,subprocess,time,uuid
import psycopg2
from psycopg2 import sql as ps
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/data-learner-stage-r53/result.json').read_text());assert prior['passed']
out=root/'evidence/data-learner-import-r55';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]};gid=102012;request=prior['request']
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def connect(auto=True):
 c=psycopg2.connect(host='127.0.0.1',port=18734,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=30000 -c lock_timeout=1000 -c citus.override_table_visibility=false',application_name='r55-learner-import');c.autocommit=auto;return c
def query(q,a=(),auto=True):
 c=connect(auto);item={'sql':q,'args':a};start=time.monotonic()
 try:
  with c.cursor() as cur:
   cur.execute(q,a) if a else cur.execute(q);value=cur.fetchall() if cur.description else None
  item['result']=value;return value
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:c.close();item['seconds']=time.monotonic()-start;r['calls'].append(item);save()
def other_data():
 c=connect();data={}
 try:
  with c.cursor() as q:
   q.execute('SELECT si.global_shard_id,si.local_oid,si.relfilenode,n.nspname,c.relname FROM partdist.shard_identity si JOIN pg_class c ON c.oid=si.local_oid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE si.global_shard_id<>%s ORDER BY 1',(gid,));rows=q.fetchall()
   for g,oid,filenode,ns,name in rows:
    q.execute(ps.SQL("SELECT count(*),md5(coalesce(jsonb_agg(to_jsonb(t) ORDER BY t::text)::text,'[]')) FROM {} AS t").format(ps.Identifier(ns,name)))
    data[str(g)]={'oid':oid,'filenode':filenode,'data':q.fetchone()}
 finally:c.close()
 return data
assert json.loads((root/'evidence/upgrade-learner-import-r55/result.json').read_text())['passed']
q='SELECT partdist.pg_raft_group_import_learner(%s,%s,%s::uuid)'
def check_physical(result):
 oid=result['local_oid'];plsn=result['physical_plsn']
 inventory=query('SELECT partdist.partwal_verify_prefix_inventory(%s::oid,%s)',(oid,plsn))[0][0]
 assert int(inventory['physical_max_plsn'])==plsn and int(inventory['prefix_count'])==plsn
 rows=query("SELECT i,orig_lsn::text,rmid,info,flags,gxid,encode(data,'hex') FROM generate_series(1,%s) i CROSS JOIN LATERAL partdist.partwal_read_record(%s::oid,i)",(plsn,oid))
 c=psycopg2.connect(host='127.0.0.1',port=18733,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=30000');c.autocommit=True
 try:
  with c.cursor() as cur:
   cur.execute("SELECT i,orig_lsn::text,rmid,info,flags,gxid,encode(data,'hex') FROM generate_series(1,%s) i CROSS JOIN LATERAL partdist.partwal_read_record(partdist.local_partition_for_shard(%s),i)",(plsn,gid));source=cur.fetchall()
 finally:c.close()
 assert rows==source
 r.setdefault('physical_checks',[]).append({'inventory':inventory,'records':rows,'source_equal':True});save()
try:
 r['before']=other_data()
 before=query('SELECT partdist.pg_raft_local_incarnation_status(%s)',(gid,))[0][0];assert before['state']=='staging'
 for auto,req in [(False,request),(True,str(uuid.uuid4()))]:
  try:query(q,(gid,2,req),auto);raise AssertionError('invalid import accepted')
  except psycopg2.Error as e:assert e.pgcode==('25001' if not auto else '55000')
 r['first']=query(q,(gid,2,request))[0][0];assert r['first']['state']=='prefix_imported_nonvoting' and not r['first']['voting'] and not r['first']['baseline_verified']
 check_physical(r['first'])
 r['repeat']=query(q,(gid,2,request))[0][0];assert r['repeat']==r['first']
 for name in ('pg_raft_hardstate','pg_raft_seen','pg_raft_initial_baseline'):assert not (root/f'node3/{name}.{gid}').exists()
 assert query('SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0] is None
 r['before_restart_hash']=hashlib.sha256((root/f'node3/pg_raft_durable_log.{gid}').read_bytes()).hexdigest()
 assert query('SELECT count(*) FROM pg_prepared_xacts')[0][0]==0
 for action in ('stop','start'):
  args=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),'/work/pg-install/bin/pg_ctl','-D',str(root/'node3'),'-w','-t','60']+(['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node3/server.log'),'start'])
  p=subprocess.run(args,capture_output=True,text=True,timeout=70);(out/(action+'.log')).write_text(p.stdout+p.stderr);assert p.returncode==0
 deadline=time.monotonic()+180
 while True:
  try:r['after_restart']=query(q,(gid,2,request))[0][0];break
  except psycopg2.Error as e:r['retry_error']={'code':e.pgcode,'message':e.diag.message_primary};save();assert time.monotonic()<deadline;time.sleep(3)
 assert r['after_restart']==r['first'];check_physical(r['after_restart'])
 assert hashlib.sha256((root/f'node3/pg_raft_durable_log.{gid}').read_bytes()).hexdigest()==r['before_restart_hash']
 assert query('SELECT partdist.pg_raft_local_incarnation_status(%s)',(gid,))[0][0]==before
 assert query('SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0] is None
 r['after']=other_data();assert r['after']==r['before']
 r['vacu_prepared']=query("SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0];assert r['vacu_prepared']==('on',0)
 r['passed']=True;save();print(json.dumps({'passed':True,'first':r['first'],'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in (2,3):(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-100000:])
 raise
