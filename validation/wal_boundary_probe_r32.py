import json,pathlib,socket,subprocess
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'wal-boundary-r32-r2';out.mkdir(exist_ok=False)
r={'scope':'real PG WAL page-boundary primitive; not alone proof of Raft apply or VACU'}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
c=None
try:
 pg='/work/pg-install/bin/pg_config';h=subprocess.check_output([pg,'--includedir-server'],text=True).strip()
 p=subprocess.run(['cc','-shared','-fPIC','-Wall','-Wextra','-Werror','-I'+h,'-o',str(out/'probe.so'),'/source/validation/wal_boundary_probe_r32.c'],capture_output=True,text=True)
 (out/'build.log').write_text(p.stdout+p.stderr);assert p.returncode==0,p.stderr
 c=psycopg2.connect(host='127.0.0.1',port=18734,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=15);c.autocommit=True
 with c.cursor() as q:
  q.execute('SET shardpg.first_shard_coordinator=off; SET citus.enable_ddl_propagation=off')
  q.execute("CREATE FUNCTION pg_temp.r32_boundary(boolean) RETURNS text AS %s,'shardpg_test_wal_boundary' LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE",(str(out/'probe.so'),))
  q.execute('SET shardpg.first_shard_coordinator=on; SET statement_timeout=15000')
  r['legacy_attempts']=[]
  for _ in range(5):
   try:q.execute('SELECT pg_temp.r32_boundary(true)');r['legacy_attempts'].append({'result':q.fetchone()[0]})
   except psycopg2.Error as e:r['legacy_attempts'].append({'sqlstate':e.pgcode,'error':str(e)});break
  assert 'error' in r['legacy_attempts'][-1] and 'WAL' in r['legacy_attempts'][-1]['error'],r
  q.execute('SELECT pg_temp.r32_boundary(false)');r['record_end_result']=q.fetchone()[0]
  q.execute("SELECT current_setting('shardpg.first_shard_coordinator')");assert q.fetchone()[0]=='on'
 r['passed']=True;save();print(json.dumps(r))
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if c:c.close()
