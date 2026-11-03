#!/usr/bin/env python3
"""Negative allocation-proof test on an isolated node, not a positive quorum test.

Set PEER_HELLO_DSN and PEER_HELLO_CLUSTER_HEX for a disposable fixture whose
control journal contains no entry at index 1000000. Changes are rolled back.
"""
import os
import sys
import uuid
import psycopg2


def main():
    dsn = os.environ.get('PEER_HELLO_DSN')
    cluster_hex = os.environ.get('PEER_HELLO_CLUSTER_HEX')
    if not dsn or not cluster_hex:
        sys.exit('set PEER_HELLO_DSN and PEER_HELLO_CLUSTER_HEX for a disposable fixture')
    gid = 87000000000000001
    with psycopg2.connect(dsn) as conn:
        with conn.cursor() as q:
            q.execute('DELETE FROM partdist.raft_group_genesis WHERE group_id=%s', (gid,))
            q.execute('SELECT partdist.pg_raft_verify_group_allocation(%s)', (gid,))
            assert q.fetchone()[0] is False
            q.execute('INSERT INTO partdist.raft_group_genesis '
                      '(group_id,cluster_uuid,generation,placement_node,change_id,control_index,control_term) '
                      'VALUES (%s,%s,%s,2,%s,1000000,1)',
                      (gid, str(uuid.UUID(cluster_hex)), gid + 1, str(uuid.uuid4())))
            q.execute('SELECT partdist.pg_raft_verify_group_allocation(%s)', (gid,))
            assert q.fetchone()[0] is False, 'a forged SQL projection must never prove commit'
            try:
                q.execute('SELECT partdist.pg_raft_group_create(%s,ARRAY[2])', (gid,))
            except psycopg2.Error as e:
                assert e.pgcode == '0A000', e
            else:
                raise AssertionError('unsafe legacy bootstrap was allowed')
        conn.rollback()
    print('missing/forged allocation and legacy bootstrap rejected; positive quorum evidence not tested')


if __name__ == '__main__':
    main()
