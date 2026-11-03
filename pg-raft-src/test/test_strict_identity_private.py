#!/usr/bin/env python3
"""Destructive-to-fixture strict identity test; never use on user PGDATA.

This script only accepts the dedicated /work/rli-admission-fixture/node and
requires RAFT_STRICT_FIXTURE=1. It stops/restarts that node and temporarily
renames its genesis guard, then restores the exact inode in a finally block.
"""
import hashlib, os, pathlib, subprocess, time
import psycopg2

base=pathlib.Path('/work/rli-admission-fixture')
data=base/'node';binary=pathlib.Path('/work/peerhello-pg/bin/pg_ctl')
guard=data/'pg_raft_node_genesis.guard';backup=data/'pg_raft_node_genesis.guard.strict-test'
log=base/'server.log';dsn='host=/work/rli-admission-fixture/socket port=18996 user=postgres dbname=postgres'
assert os.environ.get('RAFT_STRICT_FIXTURE')=='1' and data.is_dir() and binary.is_file()
assert guard.is_file() and not backup.exists()
def ctl(action):
    args=[str(binary),'-D',str(data)]
    args+=['-m','fast','-w','stop'] if action=='stop' else ['-l',str(log),'-w','start']
    subprocess.run(args,check=True,stdout=subprocess.DEVNULL,timeout=90)
def sql(q):
    c=psycopg2.connect(dsn);c.autocommit=True;cur=c.cursor();cur.execute(q);result=cur.fetchall();c.close();return result
def digest(name):
    return hashlib.sha256((data/name).read_bytes()).hexdigest()
assert sql('select partdist.pg_raft_cluster_uuid()')[0][0]=='55555555-5555-4555-8555-555555555555'
original_guard_stat=guard.stat().st_ino
ctl('stop')
before={n:digest(n) for n in ('pg_raft_hardstate','pg_raft_durable_log.0')}
os.rename(guard,backup)
try:
    ctl('start')
    state=sql('select state,leader_node_id from partdist.pg_raft_group_status() where group_id=0')[0]
    assert state==('identity_unavailable',0),state
    assert sql("select partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]==0
    assert sql("select partdist.pg_raft_peer_hello(decode(repeat('55',16),'hex'),array[5],6,5)")[0][0] is False
    ctl('stop')
    assert all(digest(n)==v for n,v in before.items()),'failed identity must not mutate hardstate or RDL'
finally:
    if backup.exists():
        if (data/'postmaster.pid').exists():
            ctl('stop')
        os.rename(backup,guard)
        assert guard.stat().st_ino==original_guard_stat
        ctl('start')
for _ in range(100):
    state=sql('select state from partdist.pg_raft_group_status() where group_id=0')[0][0]
    if state=='leader':break
    time.sleep(.1)
assert state=='leader',state
print('missing common-cert guard denies control vote/propose, preserves RDL/hardstate; exact restore recovers')
