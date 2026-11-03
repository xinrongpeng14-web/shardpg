#!/usr/bin/env python3
"""Run against an isolated, freshly initialized node 2 with voters [1, 2].

Set PEER_HELLO_DSN and PEER_HELLO_CLUSTER_HEX. The address book must include
IDs 1, 2 and 3; ID 4 must be absent. This test sends rejected Raft requests and
must never be run against a production cluster.
"""
import os
import sys

import psycopg2


def main():
    dsn = os.environ.get('PEER_HELLO_DSN')
    cluster_hex = os.environ.get('PEER_HELLO_CLUSTER_HEX')
    if not dsn or not cluster_hex:
        sys.exit('set PEER_HELLO_DSN and PEER_HELLO_CLUSTER_HEX for a disposable fixture')
    cluster = bytes.fromhex(cluster_hex.replace('-', ''))
    with psycopg2.connect(dsn) as conn:
        conn.autocommit = True
        with conn.cursor() as q:
            def scalar(sql, args=()):
                q.execute(sql, args)
                return q.fetchone()[0]

            def status():
                q.execute('SELECT current_term, cluster_size, commit_index, last_applied '
                          'FROM partdist.pg_raft_group_status() WHERE group_id=0')
                return q.fetchone()

            def hello(uuid, genesis, sender=1, target=2):
                return scalar('SELECT partdist.pg_raft_peer_hello('
                              '%s::bytea,%s::integer[],%s,%s)',
                              (uuid, genesis, sender, target))

            baseline = status()
            assert baseline[1] == 2, baseline
            vote = "SELECT partdist.pg_raft_rpc('RV 500 1 0 0 0')"
            prevote = "SELECT partdist.pg_raft_rpc('PV 500 1 0 0 0')"
            assert scalar(vote) == '0 0'
            failures = [(bytes(16), [1, 2], 1, 2),
                        (cluster, [1, 3], 1, 2),
                        (cluster, [1, 2], 1, 3),
                        (cluster, [1, 2], 4, 2),
                        (None, [1, 2], 1, 2),
                        (cluster, None, 1, 2)]
            for args in failures:
                assert hello(*args) is False, args
                assert scalar(vote) == '0 0'
            assert status() == baseline
            assert hello(cluster, [1, 2], 3) is True
            assert scalar("SELECT partdist.pg_raft_rpc('RV 500 3 0 0 0')") == '0 0'
            assert scalar("SELECT partdist.pg_raft_append_entries(500,3,0,0,0,"
                          "NULL,NULL,NULL,NULL,0,NULL)") == '0 0'
            assert status() == baseline
            assert hello(cluster, [1, 2]) is True
            assert scalar(prevote).split()[-1] == '1'
            assert scalar("SELECT partdist.pg_raft_rpc('RV 500 3 0 0 0')") == '0 0'
            assert scalar(prevote) == '0 0'  # sender mismatch cleared session
            assert hello(cluster, [1, 2]) is True
            assert hello(None, [1, 2]) is False
            assert scalar(prevote) == '0 0'  # NULL hello also cleared session
            assert status() == baseline
    print('peer identity, session fencing, and genesis voter separation passed')


if __name__ == '__main__':
    main()
