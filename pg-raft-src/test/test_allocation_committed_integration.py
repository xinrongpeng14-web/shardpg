#!/usr/bin/env python3
"""Commit allocation entries on a disposable, single-voter leader only.

Requires RAFT_ALLOCATION_DSN and RAFT_ALLOCATION_PLACEMENT. This writes
permanent consensus journal records and must never target a non-test cluster.
A single voter is not evidence of replication or majority-failure safety.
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
        sys.exit('set RAFT_ALLOCATION_DSN and RAFT_ALLOCATION_PLACEMENT for a disposable fixture')
    placement = int(placement)
    gid = 80000000000000000 + uuid.uuid4().int % 10000000000000000
    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    with conn.cursor() as q:
        q.execute('SELECT state,cluster_size FROM partdist.pg_raft_group_status() WHERE group_id=0')
        assert q.fetchone() == ('leader', 1), 'fixture must be a single-voter leader'
        q.execute('SELECT partdist.pg_raft_cluster_uuid()')
        cluster = q.fetchone()[0]
        payload = json.dumps(dict(group_id=gid, cluster_uuid=cluster, generation=gid+1,
                                  placement_node=placement, change_id=str(uuid.uuid4())))
        q.execute("SELECT partdist.pg_raft_group_propose(0,'OP_GROUP_ALLOCATE',%s)", (payload,))
        assert q.fetchone()[0] > 0
        q.execute('SELECT partdist.pg_raft_verify_group_allocation(%s)', (gid,))
        assert q.fetchone()[0] is True
        q.execute('SELECT last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')
        assert q.fetchone()[0] < 127, 'use a fresh fixture so one bounded scan covers this test'
        pending_gid = gid + 1
        pending = json.dumps(dict(group_id=pending_gid, cluster_uuid=cluster,
                                  generation=pending_gid+1, placement_node=placement,
                                  change_id=str(uuid.uuid4())))
        prepared_name = 'allocation_reconcile_' + uuid.uuid4().hex
        q.execute('BEGIN')
        q.execute("SELECT partdist.pg_raft_group_propose(0,'OP_GROUP_ALLOCATE',%s)", (pending,))
        assert q.fetchone()[0] > 0
        q.execute('PREPARE TRANSACTION %s', (prepared_name,))
        try:
            q.execute('SELECT partdist.pg_raft_verify_group_allocation(%s)', (pending_gid,))
            assert q.fetchone()[0] is False
            q.execute("SET lock_timeout='200ms'")
            try:
                q.execute('SELECT partdist.pg_raft_reconcile_group_allocations(128)')
            except psycopg2.Error as e:
                assert e.pgcode == '55P03', e
            else:
                raise AssertionError('prepared projection should bound-wait on its pending row')
        finally:
            q.execute('ROLLBACK PREPARED %s', (prepared_name,))
        q.execute('SELECT partdist.pg_raft_reconcile_group_allocations(128)')
        assert q.fetchone()[0] > 0
        q.execute('SELECT partdist.pg_raft_verify_group_allocation(%s)', (pending_gid,))
        assert q.fetchone()[0] is True
        for column in ('control_term', 'placement_node'):
            q.execute('BEGIN')
            q.execute('UPDATE partdist.raft_group_genesis SET '+column+'='+column+'+1 WHERE group_id=%s', (gid,))
            q.execute('SELECT partdist.pg_raft_verify_group_allocation(%s)', (gid,))
            assert q.fetchone()[0] is False, column
            q.execute('ROLLBACK')
        q.execute('SELECT partdist.pg_raft_verify_group_allocation(%s)', (gid,))
        assert q.fetchone()[0] is True
    conn.close()
    print('single-voter committed allocation proof and tampered projection passed; replication/fault tests not covered')


if __name__ == '__main__':
    main()
