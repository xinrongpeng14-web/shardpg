#!/usr/bin/env python3
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'projection-cancel-r21';out.mkdir(exist_ok=False)
def connect():
    return psycopg2.connect(host='127.0.0.1',port=18749,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=5)
a=connect();b=connect();b.autocommit=True;results=[]
try:
    with b.cursor() as q:
        q.execute('SET statement_timeout=10000');q.execute('SELECT state,commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0');before=q.fetchone();assert before[1]==before[2]
        q.execute('SELECT partdist.pg_raft_apply_committed()');q.fetchone()
    with a.cursor() as q:
        q.execute('SET LOCAL lock_timeout=10000');q.execute('LOCK TABLE partdist.raft_log IN ACCESS EXCLUSIVE MODE')
    with b.cursor() as q:
        q.execute("SET statement_timeout='250ms'");q.execute("SET lock_timeout='200ms'")
        start=time.monotonic()
        try:
            q.execute('SELECT partdist.pg_raft_apply_committed()');result={'value':q.fetchone()[0]}
        except psycopg2.Error as e:result={'sqlstate':e.pgcode,'message':e.diag.message_primary}
        result['seconds']=time.monotonic()-start;results.append(result); assert result.get('sqlstate')=='57014', result; assert result['seconds']<3, result
        q.execute("SET statement_timeout='5s'");q.execute("SELECT count(*) FROM pg_locks WHERE pid=pg_backend_pid() AND locktype='advisory' AND granted"); assert q.fetchone()[0]==0
finally:
    a.rollback();a.close();b.close();(out/'result.json').write_text(json.dumps({'before':before,'results':results},indent=2));print(json.dumps(results))
