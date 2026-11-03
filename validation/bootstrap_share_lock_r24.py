#!/usr/bin/env python3
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
def conn():
 c=psycopg2.connect(host='127.0.0.1',port=18733,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=5);c.autocommit=True;return c
out={};a=conn();b=conn()
try:
 with a.cursor() as q:
  q.execute('BEGIN');q.execute('LOCK TABLE public.r24_lock_probe IN SHARE MODE');q.execute('SELECT txid_current_if_assigned()');out['holder_xid']=q.fetchone()[0];assert out['holder_xid'] is None
 with b.cursor() as q:
  q.execute('SET lock_timeout=250');q.execute('SET statement_timeout=10000');q.execute('SET citus.enable_ddl_propagation=off');q.execute('SHOW shardpg.first_shard_coordinator');assert q.fetchone()[0]=='on'
  q.execute('SELECT count(*) FROM public.r24_lock_probe');assert q.fetchone()[0]==0
  for command in ['INSERT INTO public.r24_lock_probe VALUES(1)','VACUUM public.r24_lock_probe','ALTER TABLE public.r24_lock_probe ADD COLUMN forbidden integer']:
   started=time.monotonic()
   try:q.execute(command);raise AssertionError('incompatible operation was not blocked')
   except psycopg2.Error as e:out[command]={'sqlstate':e.pgcode,'seconds':time.monotonic()-started};assert e.pgcode=='55P03'
 with a.cursor() as q:q.execute('ROLLBACK')
 with b.cursor() as q:q.execute('SELECT count(*) FROM public.r24_lock_probe');assert q.fetchone()[0]==0
 out['passed']=True;print(json.dumps(out))
finally:a.close();b.close()
