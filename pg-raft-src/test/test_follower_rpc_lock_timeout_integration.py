#!/usr/bin/env python3
"""Lock timeout/cancel/cleanup on a disposable, stopped-peer follower only.

Requires PEER_HELLO_DSN and PEER_HELLO_CLUSTER_HEX. The fixture must use
node 2 with genesis voters [1,2], no live node 1, and an existing journal
entry projected in raft_log. This advances term and appends a durable record;
NEVER run against production or an active multi-node cluster.
"""
import os
import psycopg2,time,threading
dsn=os.environ['PEER_HELLO_DSN'];cluster=os.environ['PEER_HELLO_CLUSTER_HEX']
locker=psycopg2.connect(dsn);peer=psycopg2.connect(dsn);peer.autocommit=True
l=locker.cursor();q=peer.cursor();q.execute("select partdist.pg_raft_peer_hello(decode(%s,'hex'),array[1,2],1,2)",(cluster,));assert q.fetchone()[0]
q.execute('select current_term,last_log_index from partdist.pg_raft_group_status() where group_id=0');term,idx=q.fetchone()
q.execute('select term from partdist.raft_log where group_id=0 and log_index=%s',(idx,));row=q.fetchone();assert row, (term,idx)
lastterm=row[0];l.execute('LOCK TABLE partdist.raft_log IN ACCESS EXCLUSIVE MODE')
q.execute("SET lock_timeout='200ms'")
start=time.monotonic()
try:
 q.execute("select partdist.pg_raft_append_entries(%s,1,%s,%s,0,%s,%s,'OP_NOOP','{}',0,null)",(term+1,idx,lastterm,idx+1,term+1))
 raise AssertionError('expected lock timeout')
except psycopg2.Error as e:
 elapsed=time.monotonic()-start;print('timeout',e.pgcode,round(elapsed,3),flush=True);assert e.pgcode=='55P03' and elapsed<2
q.execute("select count(*) from pg_locks where pid=pg_backend_pid() and locktype='advisory' and granted and objsubid=21062");assert q.fetchone()[0]==0
q.execute("SET lock_timeout='0'")
result={}
def run():
 start=time.monotonic()
 try:q.execute("select partdist.pg_raft_append_entries(%s,1,%s,%s,0,%s,%s,'OP_NOOP','{}',0,null)",(term+2,idx,lastterm,idx+1,term+2));result['value']=q.fetchone()
 except psycopg2.Error as e:result['error']=e.pgcode
 result['elapsed']=time.monotonic()-start
thread=threading.Thread(target=run);thread.start();time.sleep(.2);peer.cancel();thread.join(4)
assert not thread.is_alive(),'cancel blocked beyond four seconds';print('cancel',result,flush=True);assert result.get('error')=='57014' and result['elapsed']<2
q.execute("select count(*) from pg_locks where pid=pg_backend_pid() and locktype='advisory' and granted and objsubid=21062");assert q.fetchone()[0]==0
locker.rollback()
q.execute("select partdist.pg_raft_append_entries(%s,1,%s,%s,0,%s,%s,'OP_NOOP','{}',0,null)",(term+3,idx,lastterm,idx+1,term+3));reply=q.fetchone()[0];print('retry',reply,flush=True);assert reply.endswith(' 1'),reply
q.execute('select current_term,last_log_index from partdist.pg_raft_group_status() where group_id=0');print('final',q.fetchone(),flush=True)
locker.close();peer.close()
