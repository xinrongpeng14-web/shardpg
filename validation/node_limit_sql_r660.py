"""Real PostgreSQL test of add_node high-ID check using mocked node observations."""
from pathlib import Path
import json
import os
import signal
import socket
import subprocess
import time
import traceback
import re
import psycopg2
from psycopg2 import sql

root=Path('/work/scale-e2e-v8')
run_name=os.environ.get('SHARDPG_NODE_LIMIT_SQL_RUN','node-limit-sql-r660')
assert re.fullmatch(r'node-limit-sql-r[0-9]+',run_name)
out=root/run_name
data=root/'term-fence-pg-r651/data'  # dedicated fixture created by this task, previously stopped
runtime=root/'runtime-fgi-private-r601'
port=19151
assert os.geteuid()!=0 and Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert not out.exists() and not (data/'postmaster.pid').exists()
with socket.socket() as s:s.bind(('127.0.0.1',port))
out.mkdir()
result={'scope':__doc__,'passed':False,'started':time.time(),'cases':[]}
started=False
def run(label,args):
 p=subprocess.run(args,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,timeout=150)
 (out/(label+'.log')).write_text(p.stdout)
 if p.returncode:raise RuntimeError(label+' failed')
try:
 src=Path('/source/pg-partdist-src/sql/scale_operations.sql').read_text()
 start=src.index('CREATE OR REPLACE FUNCTION shardpg.add_node(p_host text,p_port integer)')
 end=src.index('END $fn$;',start)+len('END $fn$;')
 function=src[start:end]
 (out/'function.sql').write_text(function)
 run('start',[str(runtime/'bin/pg_ctl'),'-D',str(data),'-l',str(out/'server.log'),'-w','-t','120','start'])
 started=True
 conn=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres')
 conn.autocommit=True
 dbname='fixture_'+run_name.replace('-','_')
 with conn.cursor() as cur:cur.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(dbname)))
 conn.close()
 conn=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname=dbname)
 conn.autocommit=True
 with conn.cursor() as cur:
  cur.execute("SET pg_raft.node_id='1'; SET pg_raft.coordinator_node_id='1'; SET fixture.target_id='32768'")
  cur.execute('CREATE SCHEMA partdist; CREATE SCHEMA shardpg')
  cur.execute('CREATE TABLE partdist.node_map(node_id integer PRIMARY KEY, hostname text, port integer, status text)')
  cur.execute("INSERT INTO partdist.node_map VALUES(1,'local',5432,'active')")
  cur.execute("CREATE FUNCTION pg_catalog.citus_is_coordinator() RETURNS boolean LANGUAGE sql AS 'SELECT true'")
  cur.execute("CREATE FUNCTION partdist.dtx_assert_standalone_add() RETURNS void LANGUAGE sql AS 'SELECT NULL::void'")
  cur.execute("CREATE FUNCTION partdist.node_admission_observation() RETURNS jsonb LANGUAGE sql AS $$SELECT '{\"identity\":{\"node_id\":1}}'::jsonb$$")
  cur.execute("CREATE FUNCTION partdist.node_admission_check_observation(jsonb,jsonb,text) RETURNS void LANGUAGE sql AS 'SELECT NULL::void'")
  cur.execute("CREATE FUNCTION partdist.addr_exec(text,integer,text) RETURNS text LANGUAGE sql AS $$SELECT jsonb_build_object('identity',jsonb_build_object('node_id',current_setting('fixture.target_id')::integer))::text$$")
  cur.execute(function)
  for label,target,existing in [('target_high',32768,False),('existing_high',2,True)]:
   cur.execute('SELECT set_config(%s,%s,false)',('fixture.target_id',str(target)))
   if existing:cur.execute("INSERT INTO partdist.node_map VALUES(32768,'old',5433,'active')")
   try:cur.execute("SELECT * FROM shardpg.add_node('new-node',5434)")
   except psycopg2.Error as e:
    result['cases'].append({'name':label,'sqlstate':e.pgcode,'message':e.diag.message_primary,'hint':e.diag.message_hint})
    assert e.pgcode=='0A000' and '32767' in e.diag.message_primary
   else:raise AssertionError(label+' was accepted')
   cur.execute('SELECT count(*) FROM partdist.node_map');assert cur.fetchone()[0]==(2 if existing else 1)
  request_src=Path('/source/pg-partdist-src/sql/node_admission.sql').read_text()
  request_start=request_src.index('CREATE OR REPLACE FUNCTION partdist.node_admission_request(')
  request_end=request_src.index('END $fn$;',request_start)+len('END $fn$;')
  cur.execute(request_src[request_start:request_end])
  for action in ('stage','activate','learner','promote'):
   try:
    cur.execute("SELECT partdist.node_admission_request('k',%s,'{\"node_id\":32768}'::jsonb,'host',5434,'00000000-0000-4000-8000-000000000001'::uuid)",(action,))
   except psycopg2.Error as e:
    result['cases'].append({'name':'direct_'+action,'sqlstate':e.pgcode,'message':e.diag.message_primary})
    assert e.pgcode=='0A000' and '32767' in e.diag.message_primary
   else:raise AssertionError(action+' was accepted')
 conn.close()
 result['passed']=True
except BaseException:
 result['error']=traceback.format_exc()
 raise
finally:
 pidfile=data/'postmaster.pid'
 if started or pidfile.exists():
  try:
   lines=pidfile.read_text().splitlines();assert len(lines)>=4 and lines[1]==str(data) and int(lines[3])==port
   pid=int(lines[0]);assert str(data).encode() in Path('/proc/%d/cmdline'%pid).read_bytes().split(b'\0')
   run('stop',[str(runtime/'bin/pg_ctl'),'-D',str(data),'-m','immediate','-w','-t','60','stop'])
  except BaseException:result['stop_error']=traceback.format_exc()
 result['finished']=time.time();(out/'result.json').write_text(json.dumps(result,indent=2))
