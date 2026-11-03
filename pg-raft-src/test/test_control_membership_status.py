#!/usr/bin/env python3
"""Read-only group-zero genesis status against a disposable PostgreSQL node."""
import os
import time
import psycopg2

conn = psycopg2.connect(os.environ['RAFT_ALLOCATION_DSN'])
conn.autocommit = True
cur = conn.cursor()
for _ in range(100):
    cur.execute('select partdist.pg_raft_membership_status(0)')
    status = cur.fetchone()[0]
    if status:
        break
    time.sleep(.1)
assert status, 'no valid control genesis'
cur.execute('select partdist.pg_raft_cluster_uuid(),partdist.pg_raft_bootstrap_voters()')
cluster, voters = cur.fetchone()
assert status['cluster_uuid'] == cluster
assert status['committed_voters'] == [int(v) for v in voters.split(',')]
assert status['local_voter'] == (status['local_node'] in status['committed_voters'])
assert status['phase'] == 'stable' and status['source'] == 'durable_config_journal'
assert status['config_index'] == status['config_term'] == 0
assert status['membership_change_supported'] is False
assert status['target_progress_available'] is False
cur.execute('select partdist.pg_raft_membership_status(1) is null')
assert cur.fetchone()[0], 'data group cannot claim unsupported evidence'
cur.execute("select exists(select 1 from pg_proc p, lateral "
            "aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a "
            "where p.oid='partdist.pg_raft_membership_status(bigint)'::regprocedure "
            "and a.grantee=0 and a.privilege_type='EXECUTE')")
assert not cur.fetchone()[0]
conn.close()
print('control genesis status matches manifest; data group and public access denied')
