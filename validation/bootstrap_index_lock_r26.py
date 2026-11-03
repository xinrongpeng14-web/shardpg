#!/usr/bin/env python3
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
def conn():
 c=psycopg2.connect(host='127.0.0.1',port=18733,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=5);c.autocommit=True;return c
out={};a=conn();b=conn()
try:
 with a.cursor() as p,b.cursor() as q:
  p.execute('SET statement_timeout=10000');q.execute('SET statement_timeout=10000');q.execute('SET lock_timeout=250');q.execute('SET citus.enable_ddl_propagation=off')
  for mode in ('SHARE','SHARE ROW EXCLUSIVE'):
   p.execute('BEGIN');p.execute('LOCK TABLE public.r24_lock_probe IN '+mode+' MODE');p.execute('SELECT txid_current_if_assigned()');case={'xid':p.fetchone()[0]};assert case['xid'] is None
   q.execute('BEGIN')
   try:q.execute('CREATE INDEX r26_lock_probe_idx ON public.r24_lock_probe(id)');case['index_result']='succeeded'
   except psycopg2.Error as e:case['index_result']=e.pgcode
   finally:q.execute('ROLLBACK');p.execute('ROLLBACK')
   out[mode]=case
  assert out['SHARE']['index_result']=='succeeded'
  assert out['SHARE ROW EXCLUSIVE']['index_result']=='55P03'
  q.execute("SELECT to_regclass('public.r26_lock_probe_idx')");assert q.fetchone()[0] is None
  out['passed']=True;print(json.dumps(out))
finally:a.close();b.close()
