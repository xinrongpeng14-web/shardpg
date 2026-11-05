"""Read exact admitted learner progress and recovery witnesses; no mutation or progress shortcut."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
r={'at':time.time(),'nodes':{}}
for n,p in ((3,18734),(51,18751)):
 c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=6,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r117-learner-diagnostic');c.autocommit=True
 try:
  d={};r['nodes'][n]=d
  with c.cursor() as q:
   for name,s in [('membership','SELECT partdist.pg_raft_membership_status(102013)'),('rli','SELECT partdist.pg_raft_local_incarnation_status(102013)'),('replay','SELECT to_jsonb(r) FROM partdist.replay_status() r'),('baseline','SELECT partdist.shard_baseline_status(local_oid) FROM partdist.shard_identity WHERE global_shard_id=102013')]:
    try:q.execute(s);d[name]=q.fetchall()
    except psycopg2.Error as e:d[name]={'code':e.pgcode,'error':str(e)[:1000]}
 finally:c.close()
p=root/'evidence/prepare-business-migration-r117'/('learner-progress-'+str(int(r['at']))+'.json');p.write_text(json.dumps(r,default=str,indent=2));print(json.dumps(r,default=str))
