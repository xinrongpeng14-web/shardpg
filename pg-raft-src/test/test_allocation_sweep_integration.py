#!/usr/bin/env python3
"""Test cyclic allocation reconciliation under continuous committed writes.

Only use a disposable single-voter fixture with an allocation at index 1.
Each loop commits another Raft record even though its SQL projection is rolled
back at the end, so this test must NEVER be run against production.
"""
import json
import os
import sys
import uuid
import psycopg2


def main():
    dsn = os.environ.get('RAFT_ALLOCATION_DSN')
    placement = os.environ.get('RAFT_ALLOCATION_PLACEMENT')
    if not dsn or not placement:
        sys.exit('set RAFT_ALLOCATION_DSN and RAFT_ALLOCATION_PLACEMENT')
    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    with conn.cursor() as q:
        q.execute('SELECT state,cluster_size,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')
        state, size, initial = q.fetchone()
        assert (state, size) == ('leader', 1) and 1 <= initial <= 100, 'use a small disposable fixture'
        q.execute('SELECT group_id FROM partdist.raft_group_genesis WHERE control_index=1')
        row = q.fetchone()
        assert row, 'fixture needs a committed allocation at index 1'
        old_gid = row[0]
        q.execute('SELECT partdist.pg_raft_cluster_uuid()')
        cluster = q.fetchone()[0]
        q.execute('BEGIN')
        try:
            q.execute('SELECT partdist.pg_raft_reconcile_group_allocations(1)')
            q.execute('DELETE FROM partdist.raft_group_genesis WHERE group_id=%s', (old_gid,))
            for i in range(initial + 2):
                gid = 60000000000000000 + uuid.uuid4().int % 10000000000000000
                payload = json.dumps(dict(group_id=gid, cluster_uuid=cluster, generation=gid+1,
                                          placement_node=int(placement), change_id=str(uuid.uuid4())))
                q.execute("SELECT partdist.pg_raft_group_propose(0,'OP_GROUP_ALLOCATE',%s)", (payload,))
                assert q.fetchone()[0] > 0
                q.execute('SELECT partdist.pg_raft_reconcile_group_allocations(1)')
                q.execute('SELECT EXISTS(SELECT 1 FROM partdist.raft_group_genesis WHERE group_id=%s)', (old_gid,))
                if q.fetchone()[0]:
                    break
            else:
                raise AssertionError('scan failed to wrap while new entries were continuously committed')
        finally:
            q.execute('ROLLBACK')
    conn.close()
    print('bounded scan wrapped and reconstructed old projection despite continuous commits')


if __name__ == '__main__':
    main()
