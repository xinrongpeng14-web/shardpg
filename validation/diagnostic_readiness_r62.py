"""Exercise the target readiness endpoint directly after source-side SQL type failure; diagnostic only."""
import json,pathlib,socket
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
r={};out=root/'evidence/data-learner-readiness-r62'
for n in (2,3):
 c=psycopg2.connect(host='127.0.0.1',port=18731+n,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=60000 -c lock_timeout=1000',application_name='r62-direct-readiness-diagnostic');c.autocommit=True
 try:
  with c.cursor() as q:
   if n==2:
    q.execute('SELECT partdist.pg_raft_membership_status(102012)');m=q.fetchone()[0];r['source']=m
    q.execute('SELECT term FROM partdist.raft_log WHERE group_id=102012 AND log_index=%s',(m['journal_commit_index'],));term=q.fetchone()[0]
    args=(102012,2,m['current_term'],m['journal_commit_index'],term,m['config_index'],m['config_term']);r['args']=args
   else:q.execute('SELECT partdist.pg_raft_group_learner_readiness(%s,%s,%s,%s,%s,%s,%s)',args);r['target']=q.fetchone()[0]
 except psycopg2.Error as e:r['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};break
 finally:c.close()
(out/'direct-target-diagnostic.json').write_text(json.dumps(r,indent=2));print(json.dumps(r))
