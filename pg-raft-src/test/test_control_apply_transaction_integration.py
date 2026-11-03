#!/usr/bin/env python3
"""Control projection vs transaction outcome on a disposable single voter.

Requires RAFT_ALLOCATION_DSN and RAFT_ALLOCATION_PLACEMENT. The test commits
Raft records even when PG transactions are rolled back: NEVER use production.
The Raft maintenance worker must be running.
"""
import json
import os
import sys
import time
import uuid
import psycopg2


def main():
    dsn=os.environ.get('RAFT_ALLOCATION_DSN')
    placement=os.environ.get('RAFT_ALLOCATION_PLACEMENT')
    if not dsn or not placement:
        sys.exit('set RAFT_ALLOCATION_DSN and RAFT_ALLOCATION_PLACEMENT')
    a=psycopg2.connect(dsn);b=psycopg2.connect(dsn)
    a.autocommit=b.autocommit=True
    qa=a.cursor();qb=b.cursor()
    qb.execute('select state,cluster_size from partdist.pg_raft_group_status() where group_id=0')
    assert qb.fetchone()==('leader',1), 'fixture must be a single-voter leader'
    qb.execute('select partdist.pg_raft_cluster_uuid()');cluster=qb.fetchone()[0]

    def propose():
        gid=86000000000000000+uuid.uuid4().int%1000000000000000
        p=json.dumps(dict(group_id=gid,cluster_uuid=cluster,generation=gid+1,
                          placement_node=int(placement),change_id=str(uuid.uuid4())))
        qa.execute('BEGIN')
        qa.execute("select partdist.pg_raft_group_propose(0,'OP_GROUP_ALLOCATE',%s)",(p,))
        idx=qa.fetchone()[0];assert idx>0
        return gid,idx

    def check(idx,gid):
        qb.execute('select last_applied from partdist.pg_raft_group_status() where group_id=0')
        applied=qb.fetchone()[0]
        qb.execute('select exists(select 1 from partdist.raft_group_genesis where group_id=%s)',(gid,))
        visible=qb.fetchone()[0]
        assert applied<idx or visible, ('cursor ahead of SQL',idx,applied,visible)
        return applied,visible

    def wait(idx,gid):
        end=time.monotonic()+30
        while time.monotonic()<end:
            applied,visible=check(idx,gid)
            if applied>=idx and visible:return
            time.sleep(.2)
        raise AssertionError(('projection did not converge',idx,applied,visible))

    for outcome in ('ROLLBACK','COMMIT'):
        gid,idx=propose()
        qa.execute('select partdist.pg_raft_apply_committed()')
        assert qa.fetchone()[0] is False, 'explicit transaction must not own apply'
        xid='control_apply_'+uuid.uuid4().hex
        qa.execute('PREPARE TRANSACTION %s',(xid,))
        check(idx,gid)
        qa.execute(outcome+' PREPARED %s',(xid,))
        wait(idx,gid)
    gid,idx=propose()  # Leave the user transaction open while maintenance applies.
    wait(idx,gid)
    qa.execute('ROLLBACK')
    applied,visible=check(idx,gid)
    assert applied>=idx and visible, 'user rollback must not rewind independent apply'
    a.close();b.close()
    print('control apply respects PG transaction outcomes and long-transaction independence')

if __name__=='__main__':main()
