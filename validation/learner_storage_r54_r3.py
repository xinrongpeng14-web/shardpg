"""Product API prepares one learner's empty catalog in a worker that already owns other shards."""
import json,pathlib,socket,time
import psycopg2
from psycopg2 import sql as ps
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/data-learner-stage-r53/result.json').read_text());assert prior['passed']
out=root/'evidence/learner-storage-r54-r3';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]};gid=102012;request=prior['request']
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def connect(auto=True):
 c=psycopg2.connect(host='127.0.0.1',port=18734,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=30000 -c lock_timeout=1000 -c citus.override_table_visibility=false',application_name='r54-storage-verifier');c.autocommit=auto;return c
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
try:
 r['before']=other_data();assert set(r['before'])=={'102011','102013'}
 code=pathlib.Path('/source/pg-partdist-src/sql/learner_storage.sql').read_text()
 query('BEGIN; SET LOCAL citus.enable_ddl_propagation=off; '+code+'\nCOMMIT;')
 q='SELECT partdist.prepare_learner_storage(%s,%s,%s::uuid)'
 try:query(q,(gid,2,request),auto=False);raise AssertionError('explicit transaction accepted')
 except psycopg2.Error as e:assert e.pgcode=='25001'
 r['first']=query(q,(gid,2,request))[0][0];assert r['first']['already_prepared'] and not r['first']['voting']
 original=json.loads((root/'evidence/learner-storage-r54-r2/result.json').read_text());assert not original['first']['already_prepared'];assert r['first']['local_oid']==int(original['first']['local_oid']);r['original_creation_evidence']='learner-storage-r54-r2/result.json'
 r['repeat']=query(q,(gid,2,request))[0][0];assert r['repeat']['already_prepared'] and r['repeat']['local_oid']==r['first']['local_oid']
 r['catalog']=query('SELECT local_oid,relfilenode,logical_relid,pg_relation_size(local_oid) FROM partdist.shard_identity WHERE global_shard_id=%s',(gid,))[0]
 assert r['catalog'][0]==r['first']['local_oid'] and r['catalog'][3]==0
 r['fence']=query("SELECT conname,convalidated,pg_get_expr(conbin,conrelid) FROM pg_constraint WHERE conrelid=%s AND conname='shardpg_learner_write_fence'",(r['first']['local_oid'],));assert r['fence']==[('shardpg_learner_write_fence',False,'false')]
 r['after']=other_data();assert r['before']==r['after']
 r['rli']=query('SELECT partdist.pg_raft_local_incarnation_status(%s)',(gid,))[0][0];assert r['rli']['state']=='staging'
 assert query('SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0] is None
 r['vacu_prepared']=query("SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0];assert r['vacu_prepared']==('on',0)
 r['passed']=True;save();print(json.dumps({'passed':True,'first':r['first'],'other_data':r['after'],'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save();(out/'failure-node3.log').write_bytes((root/'node3/server.log').read_bytes()[-100000:]);raise
