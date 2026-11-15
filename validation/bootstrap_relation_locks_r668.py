"""Real PostgreSQL relation lock compatibility, not a complete bootstrap test."""
from pathlib import Path
import json, os, socket, subprocess, time, traceback
import psycopg2

root=Path('/work/scale-e2e-v8'); out=root/'bootstrap-relation-locks-r668'
data=root/'term-fence-pg-r651/data'; runtime=root/'runtime-fgi-private-r601';port=19151
assert os.geteuid()!=0 and Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert not out.exists() and not (data/'postmaster.pid').exists()
with socket.socket() as s:s.bind(('127.0.0.1',port))
out.mkdir(); result={'scope':__doc__,'passed':False,'started':time.time()};started=False
def run(name,args):
 p=subprocess.run(args,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,timeout=150)
 (out/(name+'.log')).write_text(p.stdout)
 if p.returncode:raise RuntimeError(name+' failed')
try:
 run('start',[str(runtime/'bin/pg_ctl'),'-D',str(data),'-l',str(out/'server.log'),'-w','-t','120','start']);started=True
 def connect():return psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='fixture_node_limit_sql_r663')
 setup=connect();setup.autocommit=True
 with setup.cursor() as cur:cur.execute('CREATE TABLE bootstrap_lock_fixture_r668(id integer)')
 setup.close();writer=connect();probe=connect()
 with writer.cursor() as cur:cur.execute('INSERT INTO bootstrap_lock_fixture_r668 VALUES (1)')
 with probe.cursor() as cur:
  before=time.monotonic()
  try:cur.execute('LOCK TABLE bootstrap_lock_fixture_r668 IN SHARE ROW EXCLUSIVE MODE NOWAIT')
  except psycopg2.Error as e:
   result['busy_sqlstate']=e.pgcode;result['busy_seconds']=time.monotonic()-before
   assert e.pgcode=='55P03' and result['busy_seconds']<5
  else:raise AssertionError('writer did not prevent initial bootstrap lock')
 probe.rollback()
 with probe.cursor() as cur:cur.execute('LOCK TABLE bootstrap_lock_fixture_r668 IN ACCESS SHARE MODE NOWAIT')
 probe.rollback();writer.rollback()
 with probe.cursor() as cur:cur.execute('LOCK TABLE bootstrap_lock_fixture_r668 IN SHARE ROW EXCLUSIVE MODE NOWAIT')
 probe.rollback();writer.close();probe.close();result['passed']=True
except BaseException:
 result['error']=traceback.format_exc();raise
finally:
 pidfile=data/'postmaster.pid'
 if started or pidfile.exists():
  try:
   lines=pidfile.read_text().splitlines();assert len(lines)>=4 and lines[1]==str(data) and int(lines[3])==port
   pid=int(lines[0]);assert str(data).encode() in Path('/proc/%d/cmdline'%pid).read_bytes().split(b'\0')
   run('stop',[str(runtime/'bin/pg_ctl'),'-D',str(data),'-m','immediate','-w','-t','60','stop'])
  except BaseException:result['stop_error']=traceback.format_exc()
 result['finished']=time.time();(out/'result.json').write_text(json.dumps(result,indent=2))
