"""Targeted baseline component on onboarding-fenced empty heaps: restart and retry only; NOT the required business migration acceptance."""
import hashlib,json,pathlib,socket,subprocess,time,uuid
import psycopg2
from psycopg2 import sql as ps
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/data-learner-stage-r53/result.json').read_text());assert prior['passed']
out=root/'evidence/learner-baseline-component-r59';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]};gid=102012;request=prior['request']
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def connect(auto=True):
 c=psycopg2.connect(host='127.0.0.1',port=18734,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=120000 -c lock_timeout=1000 -c citus.override_table_visibility=false',application_name='r59-baseline-component');c.autocommit=auto;return c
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

assert json.loads((root/'evidence/upgrade-decision-replay-r58/result.json').read_text())['passed']
business=json.loads((root/'evidence/business-before-baseline-r58/result.json').read_text());assert 'shardpg_onboarding_write_fence' in business['error'];r['business_acceptance_blocked_by']='onboarding membership incomplete; do not remove fence manually'
def source_call():
 c=psycopg2.connect(host='127.0.0.1',port=18733,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=120000 -c lock_timeout=1000');c.autocommit=True
 item={'node':2,'sql':'SELECT partdist.pg_raft_group_prepare_learner_baseline(%s,%s,%s::uuid)','args':(gid,3,request)};r['calls'].append(item);save()
 try:
  with c.cursor() as cur:cur.execute(item['sql'],item['args']);v=cur.fetchone()[0]
  item['result']=v;return v
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:c.close();save()
def restore():return query('SELECT partdist.restore_learner_baseline(%s,%s,%s::uuid,90000)',(gid,2,request))[0][0]
def raw_read(n):
 # Read-only forensic inspection of the still-fenced target; this is explicitly
 # not a business routing/activation test. The NOT VALID false write fence stays.
 c=psycopg2.connect(host='127.0.0.1',port={2:18733,3:18734}[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=20000 -c citus.override_table_visibility=false');c.autocommit=False
 try:
  with c.cursor() as cur:
   if n==3:cur.execute('SET LOCAL pg_partdist.allow_replica_access=on')
   cur.execute('SELECT id,payload FROM public.r29_witness_probe_102012 ORDER BY id');return cur.fetchall()
 finally:c.rollback();c.close()
try:
 r['before']=other_data();assert r['before']['102013']['data'][0]==0
 r['source_rows']=raw_read(2);assert len(r['source_rows'])==0
 r['source_first']=source_call();r['source_verified']=source_call();assert r['source_verified']['state']=='baseline_committed'
 r['source_repeat']=source_call();assert r['source_repeat']==r['source_verified']
 r['import']=query('SELECT partdist.pg_raft_group_import_learner(%s,%s,%s::uuid)',(gid,2,request))[0][0];assert r['import']['baseline_plan']==r['source_verified']['baseline_plan']
 r['restore']=restore();assert r['restore']['baseline']['baseline_durable'] and not r['restore']['voting'] and not r['restore']['source_cleanup_allowed']
 r['target_rows_forensic']=raw_read(3);assert r['target_rows_forensic']==r['source_rows']
 r['repeat']=restore();assert r['repeat']['baseline']==r['restore']['baseline']
 r['after']=other_data();assert r['after']==r['before']
 assert query('SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0] is None
 assert query('SELECT count(*) FROM pg_prepared_xacts')[0][0]==0
 for action in ('stop','start'):
  args=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),'/work/pg-install/bin/pg_ctl','-D',str(root/'node3'),'-w','-t','60']+(['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node3/server.log'),'start'])
  p=subprocess.run(args,capture_output=True,text=True,timeout=70);(out/(action+'.log')).write_text(p.stdout+p.stderr);assert p.returncode==0
 deadline=time.monotonic()+180
 while True:
  try:r['after_restart']=restore();break
  except psycopg2.Error as e:r['retry_error']={'code':e.pgcode,'message':e.diag.message_primary};save();assert time.monotonic()<deadline;time.sleep(3)
 assert r['after_restart']['baseline']==r['restore']['baseline']
 assert raw_read(3)==r['source_rows'];assert other_data()==r['before']
 r['passed']=True;save();print(json.dumps({'passed':True,'restore':r['restore'],'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in (1,2,3):(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-120000:])
 raise
