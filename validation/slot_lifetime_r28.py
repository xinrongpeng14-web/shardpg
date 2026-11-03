#!/usr/bin/env python3
"""Real PG transaction/exit tests of production data-group context holders.
Does not authorize or test retirement, slot reuse, migration or data voting.
"""
import json,pathlib,socket,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'slot-lifetime-r28';out.mkdir(exist_ok=False)
r={'scope':'actual PostgreSQL resource cleanup for a nonvoting data group; no retirement/reuse acceptance','steps':[]}
def save(): (out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def conn():
 c=psycopg2.connect(host='127.0.0.1',port=18733,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=5);c.autocommit=True
 return c
def sql(c,s,args=()):
 with c.cursor() as q:
  q.execute(s,args)
  v=q.fetchall() if q.description else []
 r['steps'].append({'sql':s,'args':args,'result':v});save();return v
def status(c):return sql(c,'SELECT partdist.pg_raft_group_lifetime_status(102010)')[0][0]
def pin(c):
 rows=sql(c,'SELECT group_id,state FROM partdist.pg_raft_group_status()')
 assert [102010,'membership_unavailable'] in [list(row) for row in rows]
 v=status(c);assert v['present'] and v['local_transaction_pin'] and v['holders']>=1
 assert not v['closing'] and not v['retirement_supported'];return v
def drained(c):
 deadline=time.monotonic()+15
 while True:
  v=status(c)
  if v['holders']==0:return v
  assert time.monotonic()<deadline, v
  time.sleep(.05)
a=b=None;prepared=[]
try:
 a=conn();b=conn()
 r['identity_before']=sql(b,'SELECT partdist.pg_raft_local_incarnation_status(102010)')[0][0]
 assert sql(a,"SHOW shardpg.first_shard_coordinator")[0][0]=='on'
 v=status(a);assert v['present'] and not v['local_transaction_pin']
 r['initial']=drained(b)
 sql(a,'BEGIN');first=pin(a)
 for _ in range(12):pin(a)
 assert status(a)['slot_generation']==first['slot_generation']
 sql(a,'SAVEPOINT inner_pin');pin(a)
 try:sql(a,'SELECT 1/0')
 except psycopg2.Error as e:assert e.pgcode=='22012'
 sql(a,'ROLLBACK TO SAVEPOINT inner_pin')
 assert status(a)['local_transaction_pin']
 sql(a,'COMMIT');assert not status(a)['local_transaction_pin'];drained(b)
 sql(a,'BEGIN');pin(a);sql(a,'ROLLBACK');assert not status(a)['local_transaction_pin'];drained(b)
 for action in ('COMMIT','ROLLBACK'):
  gid='r28-lifetime-'+str(uuid.uuid4());sql(a,'BEGIN');pin(a)
  sql(a,'SELECT pg_current_xact_id()')
  sql(a,'PREPARE TRANSACTION %s',(gid,));prepared.append(gid)
  assert not status(a)['local_transaction_pin'];drained(b)
  assert sql(b,'SELECT gid FROM pg_prepared_xacts WHERE gid=%s',(gid,))==[(gid,)]
  sql(b,action+' PREPARED %s',(gid,));prepared.remove(gid)
 # Top-level ERROR releases holds before the client sends ROLLBACK.
 sql(a,'BEGIN');pin(a);sql(a,'SET LOCAL statement_timeout=150')
 start=time.monotonic()
 try:sql(a,'SELECT pg_sleep(30)');raise AssertionError('timeout missing')
 except psycopg2.Error as e:assert e.pgcode=='57014';r['cancel_elapsed']=time.monotonic()-start
 drained(b);sql(a,'ROLLBACK');assert not status(a)['local_transaction_pin']
 # FATAL exits go through PostgreSQL before_shmem_exit; no shared-memory reset.
 sql(a,'BEGIN');pin(a);pid=sql(a,'SELECT pg_backend_pid()')[0][0]
 postmaster_before=(root/'node2/postmaster.pid').read_text().splitlines()[0]
 assert sql(b,'SELECT pg_terminate_backend(%s)',(pid,))==[(True,)]
 a.close();a=None;drained(b)
 assert (root/'node2/postmaster.pid').read_text().splitlines()[0]==postmaster_before
 # Disconnect with a live transaction follows the same resource cleanup.
 a=conn();sql(a,'BEGIN');pin(a);a.close();a=None;drained(b)
 r['identity_after']=sql(b,'SELECT partdist.pg_raft_local_incarnation_status(102010)')[0][0]
 assert r['identity_before']==r['identity_after']
 assert sql(b,'SELECT partdist.pg_raft_group_bootstrap_allocated(102010)')[0][0]['already_prepared']
 r['final']=drained(b);r['passed']=True;save()
 print(json.dumps({'passed':True,'evidence':str(out),'cancel_elapsed':r['cancel_elapsed'],'final':r['final']}))
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if a:a.close()
 if b:
  for gid in prepared:
   try:sql(b,'ROLLBACK PREPARED %s',(gid,))
   except Exception as e:r['cleanup_error']=repr(e);save()
  b.close()
