"""Cancel only the disposable cleanup retry after repeated recorded lock contention, before
installing its fixed SQL. Cancellation is not evidence of rollback: preserve
all original request UUIDs, logs, source and target storage.
"""
import json,os,pathlib,signal,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/cleanup-business-migration-r127-r2';prior=json.loads((out/'result.json').read_text())
assert not prior.get('passed') and sum('retirement persistence outcome is unknown' in c.get('error',{}).get('message','') for c in prior['calls'])>=3
r={'scope':__doc__,'at':time.time(),'parents':[]}
for p in pathlib.Path('/proc').iterdir():
 if not p.name.isdigit():continue
 try:a=(p/'cmdline').read_bytes().rstrip(b'\0').split(b'\0')
 except FileNotFoundError:continue
 if a==[b'python3',b'/source/validation/cleanup_business_migration_r127_r2.py']:r['parents'].append(int(p.name))
assert len(r['parents'])==1,r
os.kill(r['parents'][0],signal.SIGINT)
c=psycopg2.connect(host='127.0.0.1',port=18732,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=15000 -c lock_timeout=1000',application_name='r128-cleanup-diagnostic-cancel');c.autocommit=True
try:
 with c.cursor() as q:
  q.execute("SELECT pid,application_name,state,query FROM pg_stat_activity WHERE application_name='r127-source-cleanup' AND state='active' AND query LIKE %s",('SELECT * FROM shardpg.cleanup_replica_move(%move:4:0:49:51%',));r['backends']=q.fetchall()
  r['cancelled']=[]
  for pid,app,state,query in r['backends']:
   q.execute('SELECT pg_cancel_backend(%s)',(pid,));r['cancelled'].append([pid,q.fetchone()[0]])
  q.execute("SELECT to_jsonb(o) FROM partdist.scale_operation o WHERE operation_key='move:4:0:49:51'");r['operation_after_cancel']=q.fetchall()
finally:c.close()
(out/'diagnostic-cancellation.json').write_text(json.dumps(r,indent=2,default=str));print(json.dumps(r,default=str))
