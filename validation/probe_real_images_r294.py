"""Diagnostic-only execution of the current production image verifier on
the three original nonempty replicas. The private DSO changes only its SQL
symbol name and adds PG_MODULE_MAGIC. It does NOT replace installed libraries,
enable replay, clear warnings, change membership, or authorize cleanup.
Formal acceptance must still rebuild/install the production extension and
exercise its public recovery path. This is not independent consensus proof.
"""
import hashlib,json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r286/result.json').read_text())['passed']
assert json.loads((root/'evidence/original-image-recovery-r287/result.json').read_text()).get('error')
out=root/'evidence/image-diagnostic-r294';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'steps':[],'images':{}};cs={}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def run(command,label):
 p=subprocess.run(command,capture_output=True,text=True,timeout=300)
 (out/(label+'.log')).write_text(p.stdout+p.stderr)
 r['steps'].append({'command':command,'code':p.returncode});save();assert p.returncode==0,label
def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  if n not in cs:
   cs[n]=psycopg2.connect(host='127.0.0.1',port={47:18747,3:18734,51:18751}[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=120000 -c lock_timeout=2000',application_name='r294-readonly-image-diagnostic');cs[n].autocommit=True
  with cs[n].cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'context':e.diag.context};raise
 finally:x['seconds']=time.time()-x['at'];save()
try:
 source=pathlib.Path('/source/pg-partdist-src/src/replay/replica_log_image.c').read_bytes()
 r['production_source_sha256']=hashlib.sha256(source).hexdigest();save()
 renamed=source.decode().replace('partdist_shard_log_image_status','validation_shard_log_image_status')
 code='#include "postgres.h"\n#include "fmgr.h"\nPG_MODULE_MAGIC;\n'+renamed
 (out/'image_verifier.c').write_text(code)
 run(['python3','/source/pg-partdist-src/test/test_log_image_postbaseline.py'],'classifier-component')
 include=subprocess.check_output(['/work/pg-install/bin/pg_config','--includedir-server'],text=True).strip()
 run(['cc','-shared','-fPIC','-Werror=implicit-function-declaration','-I'+include,'-I/work/pg-install/include','-I/source/pg-partdist-src/include',str(out/'image_verifier.c'),'/work/pg-install/lib/postgresql/pg_partdist.so','-o',str(out/'image_verifier.so')],'build-diagnostic')
 r['warnings_before']={n:hashlib.sha256((root/f'node{n}/pg_parwal/{oid}/diverged').read_bytes()).hexdigest() for n,oid in ((47,27054),(3,26233),(51,18496))};save()
 for n,oid in ((47,27054),(3,26233),(51,18496)):
  sql(n,'SET citus.enable_ddl_propagation=off')
  sql(n,"CREATE FUNCTION pg_temp.r294_image(oid,bigint) RETURNS jsonb AS %s,'validation_shard_log_image_status' LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE",(str(out/'image_verifier.so'),))
  end=time.monotonic()+240
  while True:
   boundary=sql(n,'SELECT partdist.pg_raft_group_committed_plsn(102013)')[0][0]
   try:
    proof=sql(n,'SELECT pg_temp.r294_image(%s::oid,%s)',(oid,boundary))[0][0]
    assert proof['physical_images_verified'] and not proof['warning_archival_authorized']
    r['images'][n]=proof;save();break
   except psycopg2.Error as e:
    if e.pgcode not in ('55P03','55000','57014') or time.monotonic()>end:raise
    time.sleep(3)
 r['diagnostic_passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:
 for c in cs.values():c.close()
 r['production_pipeline_passed']=False
 r['warnings_after']={n:hashlib.sha256((root/f'node{n}/pg_parwal/{oid}/diverged').read_bytes()).hexdigest() for n,oid in ((47,27054),(3,26233),(51,18496))}
 save()
print(json.dumps({'diagnostic_passed':r.get('diagnostic_passed',False),'production_pipeline_passed':False,'evidence':str(out)}))
