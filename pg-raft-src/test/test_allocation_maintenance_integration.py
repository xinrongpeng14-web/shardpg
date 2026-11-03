#!/usr/bin/env python3
"""Test autonomous projection recovery on a disposable single-voter leader.

Set RAFT_ALLOCATION_DSN and RAFT_ALLOCATION_PLACEMENT. The test writes a
permanent committed control-journal entry and must never target production.
"""
import json
import os
import sys
import time
import uuid
import psycopg2


def main():
    dsn = os.environ.get('RAFT_ALLOCATION_DSN')
    placement = os.environ.get('RAFT_ALLOCATION_PLACEMENT')
    if not dsn or not placement:
        sys.exit('set RAFT_ALLOCATION_DSN and RAFT_ALLOCATION_PLACEMENT for a disposable fixture')
    gid = 70000000000000000 + uuid.uuid4().int % 10000000000000000
    xid = 'auto_allocation_' + uuid.uuid4().hex
    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    with conn.cursor() as q:
        q.execute('SELECT state,cluster_size FROM partdist.pg_raft_group_status() WHERE group_id=0')
        assert q.fetchone() == ('leader', 1), 'fixture must be a single-voter leader'
        q.execute('SELECT partdist.pg_raft_cluster_uuid()')
        cluster = q.fetchone()[0]
        payload = json.dumps(dict(group_id=gid, cluster_uuid=cluster, generation=gid+1,
                                  placement_node=int(placement), change_id=str(uuid.uuid4())))
        q.execute('BEGIN')
        q.execute("SELECT partdist.pg_raft_group_propose(0,'OP_GROUP_ALLOCATE',%s)", (payload,))
        assert q.fetchone()[0] > 0
        q.execute('PREPARE TRANSACTION %s', (xid,))
        q.execute('ROLLBACK PREPARED %s', (xid,))
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            q.execute('SELECT partdist.pg_raft_verify_group_allocation(%s)', (gid,))
            if q.fetchone()[0]:
                break
            time.sleep(1)
        else:
            raise AssertionError('maintenance did not reconstruct the rolled-back projection')
    conn.close()
    print('maintenance recovered a rolled-back committed allocation projection')


if __name__ == '__main__':
    main()
