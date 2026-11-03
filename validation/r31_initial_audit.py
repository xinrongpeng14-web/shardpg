import json,pathlib,socket,psycopg2,time
r=pathlib.Path('/work/scale-e2e-v8'); assert socket.gethostname()=='118ac2a4668c' and (r/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
o={'scope':'read only audit; no restart or proposal','nodes':{}};p=r/'evidence'/'r31-initial-readonly-audit.json';assert not p.exists()
for n,port in {1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}.items():
 c=None;v={};o['nodes'][n]=v
 try:
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(r/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=15); c.autocommit=True
  with c.cursor() as q:
   q.execute('SET statement_timeout=12000');q.execute("SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.pg_raft_node_identity_status()->>'state'");v['vacu_prepared_identity']=q.fetchone()
   q.execute('SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0');v['control']=q.fetchone()
   q.execute('SELECT term FROM partdist.raft_log WHERE group_id=0 AND log_index=%s',(v['control'][2],));v['diagnostic_commit_term']=q.fetchone()
 except Exception as e:v['error']=str(e)
 finally:
  if c:c.close()
 p.write_text(json.dumps(o,indent=2,default=str));print(json.dumps({n:v}),flush=True)
