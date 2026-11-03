#!/usr/bin/env python3
import fcntl,json,pathlib,socket,threading,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');expected='nonblocking_after_fix';label='rli-runtime-lock-r27'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/label;out.mkdir(exist_ok=False);result={'expected':expected};c=psycopg2.connect(host='127.0.0.1',port=18733,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=5);c.autocommit=True
with c.cursor() as q:q.execute('SET statement_timeout=250');q.execute('SELECT partdist.pg_raft_local_incarnation_status(102010)');result['before']=q.fetchone()[0]
def run():
 start=time.monotonic()
 try:
  with c.cursor() as q:q.execute('SELECT partdist.pg_raft_local_incarnation_status(102010)');result['value']=q.fetchone()[0]
 except psycopg2.Error as e:result['sqlstate']=e.pgcode;result['message']=e.diag.message_primary
 result['elapsed']=time.monotonic()-start
 if expected=='nonblocking_after_fix':
  start=time.monotonic()
  try:
   with c.cursor() as q:q.execute('SELECT partdist.pg_raft_group_bootstrap_allocated(102010)');result['bootstrap_value']=q.fetchone()[0]
  except psycopg2.Error as e:result['bootstrap_sqlstate']=e.pgcode
  result['bootstrap_elapsed']=time.monotonic()-start
try:
 with (root/'node2/pg_raft_local_incarnation.lock').open('r+b') as f:
  fcntl.lockf(f,fcntl.LOCK_EX);thread=threading.Thread(target=run);thread.start();time.sleep(1);result['still_waiting_after_one_second']=thread.is_alive();fcntl.lockf(f,fcntl.LOCK_UN)
 thread.join(5);assert not thread.is_alive();(out/'result.json').write_text(json.dumps(result,indent=2));print(json.dumps(result))
 if expected=='blocked_before_fix':assert result['still_waiting_after_one_second'] is True and result.get('sqlstate')=='57014' and result['elapsed']>=1
 else:assert result['still_waiting_after_one_second'] is False and result.get('sqlstate')=='55P03' and result.get('bootstrap_sqlstate')=='55P03'
 with c.cursor() as q:
  q.execute('SET statement_timeout=15000');q.execute('SELECT partdist.pg_raft_local_incarnation_status(102010)');assert q.fetchone()[0]==result['before']
  q.execute('SELECT partdist.pg_raft_group_bootstrap_allocated(102010)');assert q.fetchone()[0]['already_prepared'] is True
 result['passed']=True;(out/'result.json').write_text(json.dumps(result,indent=2))
finally:c.close()
