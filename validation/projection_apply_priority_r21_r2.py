#!/usr/bin/env python3
import json,pathlib,socket,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'projection-apply-priority-r21-r2';out.mkdir(exist_ok=False)
report={'scope':'independent NOOP test; first test timed out before observing its durable outcome; no replay of its request', 'probe':str(uuid.uuid4())}
def save():(out/'result.json').write_text(json.dumps(report,indent=2))
def conn(n):return psycopg2.connect(host='127.0.0.1',port={1:18732,2:18733,3:18734,49:18749}[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=5)
def sql(n,s,args=()):
 c=conn(n);c.autocommit=True
 try:
  with c.cursor() as q:q.execute('SET statement_timeout=30000');q.execute(s,args);return q.fetchall()
 finally:c.close()
def state(n):return sql(n,'SELECT state,current_term,last_log_index,commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
a=conn(49)
try:
 states={n:state(n) for n in (1,2,3)};leader=next(n for n,s in states.items() if s[0]=='leader');report['leader']=leader;report['before']=state(49)
 with a.cursor() as q:q.execute('SET LOCAL lock_timeout=10000');q.execute('LOCK TABLE partdist.raft_log IN ACCESS EXCLUSIVE MODE')
 save();idx=sql(leader,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP',%s)",(json.dumps({'probe':report['probe']}),))[0][0];assert idx>0;report['index']=idx;save()
 end=time.monotonic()+60
 while True:
  s=state(49);report['while_projection_locked']=s;save()
  if s[3]>=idx and s[4]>=idx:break
  if time.monotonic()>end:raise RuntimeError(('diagnostic lock blocked state machine',s,idx))
  time.sleep(.25)
 a.rollback();a.close();a=None
 end=time.monotonic()+60
 while True:
  rows=sql(49,'SELECT term,op_type,committed FROM partdist.raft_log WHERE group_id=0 AND log_index=%s',(idx,))
  if rows and rows[0][1:] == ('OP_NOOP',True):break
  if time.monotonic()>end:raise RuntimeError('diagnostic projection did not repair')
  time.sleep(.25)
 report['repaired_sql']=rows;report['after']=state(49);report['passed']=True;save();print(json.dumps(report))
except BaseException as e:report['error']=repr(e);save();raise
finally:
 if a is not None:a.rollback();a.close()
