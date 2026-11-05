"""Reproduce PREPARE-held relation lock preventing local replica discovery.
This is a lock lifecycle test, not business transaction or power-loss evidence.
Leaves the exact prepared transaction in place for the fixed-binary resume.
"""
import json,pathlib,socket,subprocess,time,sys
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/('data-prepare-lock-r39-r2' if '--r2' in sys.argv else 'data-prepare-lock-r39');out.mkdir(exist_ok=False)
r={'scope':__doc__,'prepared_gid':'r39_data_restore_lock','group_id':102012}
def save():(out/'before-fix.json').write_text(json.dumps(r,indent=2,default=str))
def conn():
 c=psycopg2.connect(host='127.0.0.1',port=18733,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10);c.autocommit=True;return c
def ctl(a):
 p=subprocess.run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/'node2'),'-w','-t','60']+(['-m','fast','stop'] if a=='stop' else ['-l',str(root/'node2'/'server.log'),'start']),capture_output=True,text=True,timeout=90)
 (out/(a+'.log')).write_text(p.stdout+p.stderr);assert p.returncode==0
try:
 with conn() as c:
  with c.cursor() as q:
   q.execute("SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)");assert q.fetchone()==('on',0)
   # Only a relation lock is acquired: no heap, routing, or membership edits.
   q.execute("BEGIN; SET LOCAL citus.override_table_visibility=off; SET LOCAL citus.enable_manual_changes_to_shards=on; LOCK TABLE public.r29_witness_probe_102012 IN ROW EXCLUSIVE MODE; PREPARE TRANSACTION 'r39_data_restore_lock'")
   r['prepared']=True;save()
 ctl('stop');ctl('start')
 c=conn()
 with c.cursor() as q:
  q.execute("SELECT gid FROM pg_prepared_xacts");r['prepared_after_restart']=q.fetchall();assert ('r39_data_restore_lock',) in r['prepared_after_restart']
  q.execute("SET statement_timeout='5s'; SET lock_timeout='2s'")
  try:q.execute('SELECT partdist.pg_raft_restore_local_replicas()');r['restore_result']=q.fetchall()
  except psycopg2.Error as e:r['restore_error']={'code':e.pgcode,'message':e.diag.message_primary,'context':e.diag.context}
  q.execute("SELECT mode,granted,pid FROM pg_locks WHERE relation='public.r29_witness_probe_102012'::regclass");r['locks']=q.fetchall()
 c.close()
 r['reproduced']=r.get('restore_error',{}).get('code') in ('55P03','57014')
 assert r['reproduced'],r
 save();(out/'before-fix-node2.log').write_bytes((root/'node2'/'server.log').read_bytes()[-120000:]);print(json.dumps(r,default=str))
except BaseException as e:r['error']=repr(e);save();raise
