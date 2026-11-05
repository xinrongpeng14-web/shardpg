"""Read-only evidence for the initial-admission restart failure."""
import json,pathlib,socket
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'data-recovery-r39';out.mkdir(exist_ok=True)
r={}
for n,g,oid in [(2,102010,18038),(3,102011,26215)]:
 c=psycopg2.connect(host='127.0.0.1',port=18731+n,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10);c.autocommit=True
 r[n]={}
 with c.cursor() as q:
  q.execute('SET statement_timeout=15000')
  for label,s,args in [
   ('state','SELECT * FROM partdist.pg_raft_group_status() WHERE group_id=%s',(g,)),
   ('membership','SELECT partdist.pg_raft_membership_status(%s)',(g,)),
   ('inventory','SELECT partdist.partwal_verify_prefix_inventory(%s::oid,0)',(oid,)),
   ('log','SELECT log_index,term,op_type,payload,committed FROM partdist.raft_log WHERE group_id=%s ORDER BY log_index',(g,)),
   ('identity','SELECT * FROM partdist.shard_identity WHERE global_shard_id=%s',(g,)),
   ('prepared','SELECT gid,transaction FROM pg_prepared_xacts',())]:
   try:q.execute(s,args);r[n][label]=q.fetchall()
   except psycopg2.Error as e:r[n][label]={'code':e.pgcode,'message':e.diag.message_primary}
 c.close()
(out/'inspection.json').write_text(json.dumps(r,indent=2,default=str));print(json.dumps(r,default=str))
