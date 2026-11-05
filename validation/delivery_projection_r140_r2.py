"""Real canonical recovery and legacy delivery-cache fault injection.
SQL cache faults are confined to a transaction that rolls back. No original
business rows, ParWAL, RDL or membership records are edited or manufactured.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-delivery-r140/result.json').read_text())['passed']
out=root/'evidence/delivery-projection-r140-r2';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]}
ports={3:18734,51:18751}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def connect(n):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',
  passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000 -c lock_timeout=3000',
  application_name='r140-cache-projection');c.autocommit=True;return c
def execute(c,n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save()
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['rows']=q.fetchall() if q.description else None;return item['rows']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:item['seconds']=time.time()-item['at'];save()
def sql(n,s,args=()):
 c=connect(n)
 try:return execute(c,n,s,args)
 finally:c.close()
c=None
try:
 members={n:sql(n,'SELECT partdist.pg_raft_membership_status(102012)')[0][0] for n in ports}
 leader=next(n for n,m in members.items() if m['role']=='leader');r['leader']=leader
 deadline=time.monotonic()+300
 while sql(leader,'SELECT partdist.dtx_refresh(102012)')!=[(True,)]:
  # This is a nonblocking observer: false means the replication claim is
  # busy, not a failed durable write. Do not inject cache faults until ready.
  assert time.monotonic()<deadline,'committed projection remained busy'
  time.sleep(3)
  members={n:sql(n,'SELECT partdist.pg_raft_membership_status(102012)')[0][0] for n in ports}
  leader=next(n for n,m in members.items() if m['role']=='leader');r['leader']=leader

 original=sql(leader,'SELECT to_jsonb(o) FROM partdist.dtx_outcome o WHERE dtxid=81921')[0][0]
 assert original['forgotten_plsn']==650 and original['commit_ts']==2600007
 r['outcome_before']=original
 c=connect(leader);execute(c,leader,'BEGIN')
 before=execute(c,leader,'SELECT partdist.pg_raft_group_committed_plsn(102012)')[0][0]
 assert execute(c,leader,'SELECT count(*) FROM partdist.dtx_decision WHERE dtxid IN (81921,9000000000000140)')==[(0,)]
 # Reproduce old peer-probe cache shapes with no authoritative log position.
 execute(c,leader,"INSERT INTO partdist.dtx_decision(dtxid,coord_gsid,verdict,commit_ts,participants,decided_plsn,acked) VALUES (81921,102012,2,0,ARRAY[102012]::bigint[],0,ARRAY[102012]::bigint[]),(9000000000000140,102012,1,999999999,ARRAY[102012]::bigint[],0,ARRAY[102012]::bigint[])")
 assert execute(c,leader,'SELECT verdict,commit_ts FROM partdist.dtx_effective_decision WHERE dtxid=81921')==[(1,2600007)]
 assert execute(c,leader,'SELECT count(*) FROM partdist.dtx_effective_decision WHERE dtxid=9000000000000140')==[(0,)]
 # ACK must not convert the synthetic complete row into a durable FORGET.
 assert execute(c,leader,'SELECT partdist.dtx_ack(102012,9000000000000140,ARRAY[102012]::bigint[])')==[(True,)]
 assert execute(c,leader,'SELECT count(*) FROM partdist.dtx_decision WHERE dtxid IN (81921,9000000000000140)')==[(0,)]
 assert execute(c,leader,'SELECT partdist.pg_raft_group_committed_plsn(102012)')==[(before,)]
 assert execute(c,leader,'SELECT count(*) FROM partdist.dtx_outcome WHERE dtxid=9000000000000140')==[(0,)]
 execute(c,leader,'ROLLBACK');c.close();c=None;r['fault_transaction_rolled_back']=True;save()
 assert sql(leader,'SELECT to_jsonb(o) FROM partdist.dtx_outcome o WHERE dtxid=81921')[0][0]==original
 for n in ports:
  assert sql(n,'SELECT * FROM partdist.dtx_peek(102012,81921)')==[(1,2600007)]
  assert sql(n,'SELECT * FROM partdist.dtx_peek(102012,9000000000000140)')==[]
  assert sql(n,'SELECT count(*) FROM partdist.dtx_decision WHERE dtxid IN (81921,9000000000000140)')==[(0,)]
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if c:c.close()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-120000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
