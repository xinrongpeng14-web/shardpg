#!/usr/bin/env python3
"""Expose leader self-vote vs transaction-owned descriptor durability.

Requires a freshly initialized disposable 3-node fixture. Exit 1 means the
defect is reproduced, NOT a passing safety test. Stops only fixture processes.
The immediate shutdown exercises process crash recovery, not power loss.
"""
import json
import os
from pathlib import Path
import subprocess
import time
import psycopg2

root=Path('/work/fault-test')
marker=root/'DISPOSABLE-RAFT-FIXTURE'
if (os.environ.get('SHARDPG_TEST_ISOLATED')!='1' or not Path('/.dockerenv').exists() or
        os.uname().nodename!=os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') or
        not marker.is_file() or marker.is_symlink() or
        marker.read_text().strip()!='SHARDPG DISPOSABLE FAULT TEST ONLY' or
        (root/'active').exists()):
    raise SystemExit('Refusing: dedicated disposable fixture required.')
evidence=root/'leader-prepare-gap'
evidence.mkdir(exist_ok=False)
pg='/work/pg-install/bin/pg_ctl'

def connect(n):
    c=psycopg2.connect(host='127.0.0.1',port=18531+n,dbname='postgres',user='postgres',connect_timeout=5)
    c.autocommit=True
    return c

def q(c,sql,args=()):
    with c.cursor() as cur:
        cur.execute(sql,args)
        return cur.fetchall() if cur.description else []

def stop(n,mode='fast'):
    subprocess.run([pg,'-D',str(root/f'node{n}'),'-m',mode,'-w','stop'],check=True)

def start(n):
    subprocess.run([pg,'-D',str(root/f'node{n}'),'-l',str(root/f'node{n}'/'server.log'),'-w','start'],check=True)

conns={n:connect(n) for n in (1,2,3)}
txn=None
try:
    deadline=time.monotonic()+30
    while True:
        states={n:q(c,'SELECT state,current_term FROM partdist.pg_raft_group_status() WHERE group_id=0')[0] for n,c in conns.items()}
        leaders=[n for n,s in states.items() if s[0]=='leader']
        if len(leaders)==1: break
        if time.monotonic()>deadline: raise RuntimeError(f'no unique leader: {states}')
        time.sleep(0.2)
    leader=leaders[0]
    others=[n for n in (1,2,3) if n!=leader]
    keep,offline=others
    conns[offline].close(); stop(offline)
    print(f'leader={leader}; reachable follower={keep}; third node {offline} stopped before proposal.',flush=True)
    txn=connect(leader)
    txn.autocommit=False
    q(txn,'SET LOCAL statement_timeout=30000')
    index=q(txn,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
    if index<=0: raise RuntimeError('proposal did not reach its claimed majority; defect not covered')
    own=q(txn,'SELECT count(*) FROM partdist.raft_log WHERE group_id=0 AND log_index=%s',(index,))[0][0]
    observer=q(conns[leader],'SELECT count(*) FROM partdist.raft_log WHERE group_id=0 AND log_index=%s',(index,))[0][0]
    remote=q(conns[keep],'SELECT count(*) FROM partdist.raft_log WHERE group_id=0 AND log_index=%s',(index,))[0][0]
    print(f'claimed committed index={index}; SQL descriptor rows: own txn={own}, other local txn={observer}, follower={remote}',flush=True)
    assert (own,observer,remote)==(1,0,1)
    q(txn,"PREPARE TRANSACTION 'raft-durability-probe'")
    txn.close(); txn=None
    assert q(conns[leader],"SELECT count(*) FROM pg_prepared_xacts WHERE gid='raft-durability-probe'")[0][0]==1
    conns[keep].close(); stop(keep)
    conns[leader].close(); stop(leader,'immediate')
    start(leader)
    conns[leader]=connect(leader)
    c=conns[leader]
    state=q(c,'SELECT state,commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
    visible=q(c,'SELECT count(*) FROM partdist.raft_log WHERE group_id=0 AND log_index=%s',(index,))[0][0]
    print(f'After process crash/restart with PREPARE unresolved: state={state}, visible descriptor={visible}',flush=True)
    assert state[0]=='log_unavailable' and state[1]>=index and visible==0
    q(c,"ROLLBACK PREPARED 'raft-durability-probe'")
    visible=q(c,'SELECT count(*) FROM partdist.raft_log WHERE group_id=0 AND log_index=%s',(index,))[0][0]
    (evidence/'result.json').write_text(json.dumps(dict(leader=leader,follower=keep,offline=offline,index=index,
                                                      state=state,visible_after_rollback_prepared=visible),indent=2))
    (evidence/'hardstate').write_bytes((root/f'node{leader}'/'pg_raft_hardstate').read_bytes())
    assert visible==0
    print('KNOWN DEFECT: self vote counted before local descriptor escaped PREPARE/ROLLBACK; only one of three nodes has a committed SQL descriptor. Independent durable log integration remains required.',flush=True)
    raise SystemExit(1)
finally:
    if txn: txn.close()
    for c in conns.values(): c.close()
    for n in (1,2,3):
        if subprocess.run([pg,'-D',str(root/f'node{n}'),'status'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode==0:
            stop(n)
