"""Read installed fixed migration SQL and lock waits without modifying it."""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/switch-business-migration-r124';r={'at':time.time(),'nodes':{}}
for n,p in ((1,18732),(3,18734),(51,18751)):
 c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=15000 -c lock_timeout=1000',application_name='r124-switch-sql-observation');c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute("SELECT pid,application_name,wait_event_type,wait_event,pg_blocking_pids(pid),extract(epoch from clock_timestamp()-query_start)::int,left(query,180) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active' AND (wait_event_type='Lock' OR query ILIKE '%append_entries%' OR query ILIKE '%verify_replicas%')")
   r['nodes'][n]=q.fetchall()
   if n==1:
    q.execute("SELECT prosrc FROM pg_proc WHERE oid='shardpg.switch_replica_move(text)'::regprocedure");body=q.fetchone()[0];(out/'installed-switch-function.sql').write_text(body)
    q.execute("SELECT prosrc FROM pg_proc WHERE oid='partdist.replica_move_member_request(text,bigint,text)'::regprocedure");helper=q.fetchone()[0];(out/'installed-member-request-function.sql').write_text(helper)
    r['installed_hash']=hashlib.sha256(body.encode()).hexdigest();r['resume_joint_present']='final_durable_uncommitted' in body
 except psycopg2.Error as e:r['nodes'][n]={'error':e.pgcode,'message':e.diag.message_primary}
 finally:c.close()
(out/f'sql-observation-{int(r["at"])}.json').write_text(json.dumps(r,indent=2,default=str));print(json.dumps(r,default=str))
