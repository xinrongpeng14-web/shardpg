import hashlib,json,pathlib,socket
import psycopg2
r=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (r/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=r/'evidence'/'bootstrap-wal-boundary-r32';v=json.loads((prior/'result.json').read_text());assert v['bootstrap']['already_prepared'] is True and v['bootstrap']['state']=='prepared_nonvoting'
o=r/'evidence'/'bootstrap-wal-boundary-r32-resume';o.mkdir(exist_ok=False);v['resumes']=str(prior);v['fixture_error']=v.pop('error');c=None
try:
 c=psycopg2.connect(host='127.0.0.1',port=18733,user='postgres',dbname='postgres',passfile=str(r/'pgpass'),connect_timeout=15);c.autocommit=True
 with c.cursor() as q:
  q.execute('SELECT partdist.pg_raft_local_incarnation_status(102010)');v['identity_after']=q.fetchone()[0];assert v['identity_after']==v['identity_before']
  v['files_after']={name:hashlib.sha256((r/'node2'/name).read_bytes()).hexdigest() for name in v['files_before']};assert v['files_after']==v['files_before']
  q.execute("SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)");v['vacu_prepared']=q.fetchone();assert v['vacu_prepared']==('on',0)
 v['passed']=True;print(json.dumps({'passed':True,'evidence':str(o),'bootstrap':v['bootstrap']}))
except BaseException as e:v['error']=repr(e);raise
finally:
 (o/'result.json').write_text(json.dumps(v,indent=2,default=str))
 if c:c.close()
