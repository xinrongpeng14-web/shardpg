"""Read-only evidence for the r60 data group election stall."""
import json,pathlib,socket
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/upgrade-learner-admission-r60';r={}
for n,port in [(2,18733),(3,18734)]:
 c=psycopg2.connect(host='127.0.0.1',port=port,dbname='postgres',user='postgres',passfile=str(root/'pgpass'),options='-c statement_timeout=15000 -c lock_timeout=1000',application_name='r60-readonly-stall');c.autocommit=True;r[n]={}
 try:
  with c.cursor() as q:
   for name,sql in [('groups','SELECT * FROM partdist.pg_raft_group_status()'),('lifetime','SELECT partdist.pg_raft_group_lifetime_status(group_id) FROM partdist.pg_raft_group_status()'),('locks',"SELECT pid,locktype,mode,granted,classid,objid,objsubid,virtualtransaction FROM pg_locks WHERE locktype='advisory'"),('activity',"SELECT pid,backend_type,state,wait_event_type,wait_event,pg_blocking_pids(pid),clock_timestamp()-query_start,left(query,300) FROM pg_stat_activity WHERE datname=current_database() AND (state<>'idle' OR backend_type<>'client backend')")]:
    try:q.execute(sql);r[n][name]={'columns':[d.name for d in q.description],'rows':q.fetchall()}
    except psycopg2.Error as e:r[n][name]={'code':e.pgcode,'error':e.diag.message_primary}
 finally:c.close()
 (out/'stall-r60.json').write_text(json.dumps(r,indent=2,default=str))
print(json.dumps(r,default=str))
