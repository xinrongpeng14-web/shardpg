"""Read-only diagnostic during the original CLI switch; no state edits."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/switch-business-migration-r124';assert out.is_dir()
r={'at':time.time(),'observations':{}}
for n,p in ((1,18732),(3,18734),(51,18751)):
 c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=15000 -c lock_timeout=1000',application_name='r124-switch-observation');c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute("SELECT pid,application_name,state,wait_event_type,wait_event,extract(epoch from clock_timestamp()-query_start)::int,left(query,200) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active' AND (query ILIKE '%switch_replica%' OR query ILIKE '%verify_replicas%' OR query ILIKE '%physical_status%' OR query ILIKE '%replica_route%' OR query ILIKE '%activate_table%')")
   r['observations'][n]={'activity':q.fetchall()}
   if n==1:
    q.execute("SELECT to_jsonb(o) FROM partdist.scale_operation o WHERE operation_key='move:4:0:49:51'");r['operation']=q.fetchall()
 except psycopg2.Error as e:r['observations'][n]={'error':e.pgcode,'message':e.diag.message_primary}
 finally:c.close()
(out/f'observation-{int(r["at"])}.json').write_text(json.dumps(r,indent=2,default=str));print(json.dumps(r,default=str))
