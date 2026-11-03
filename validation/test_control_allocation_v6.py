#!/usr/bin/env python3
"""Three-node committed allocation and automatic SQL projection recovery.

Runs only in the marked disposable v6 fixture. This is evidence for the
control allocation record, not authorization to create a voting data group.
"""
import hashlib
import json
import os
from contextlib import closing
from pathlib import Path
import subprocess
import time
import uuid

import psycopg2

ROOT = Path('/work/scale-e2e-v6')
MARKER = ROOT / 'DISPOSABLE-SCALE-FIXTURE'
OUT = ROOT / 'evidence' / 'control-allocation-v6.json'
BIN = Path('/work/pg-install/bin')
UUID = '51f02f06-5dad-4aa5-91ec-280ff6499f33'
assert os.environ.get('SHARDPG_TEST_ISOLATED') == '1'
assert Path('/.dockerenv').exists()
assert os.uname().nodename == os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME')
assert MARKER.is_file() and not MARKER.is_symlink()
assert MARKER.read_text().strip() == 'SHARDPG DISPOSABLE SCALE TEST ONLY'
assert not OUT.exists()
OUT.parent.mkdir(exist_ok=True, mode=0o700)


def connect(node):
    c = psycopg2.connect(host='127.0.0.1', port=18631 + node,
                         dbname='postgres', user='postgres', connect_timeout=5)
    c.autocommit = True
    return c


def q(node, sql, args=()):
    with closing(connect(node)) as c, c.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall() if cur.description else []


def status():
    return {node: q(node, 'SELECT state,current_term,leader_node_id,commit_index,last_applied '
                          'FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
            for node in (1, 2, 3)}


def proof(gid):
    return {node: bool(q(node, 'SELECT partdist.pg_raft_verify_group_allocation(%s)',
                         (gid,))[0][0]) for node in (1, 2, 3)}


def row(gid):
    return {node: q(node, 'SELECT group_id,cluster_uuid::text,generation::text,'
                         'placement_node,change_id::text,control_index,control_term,state '
                         'FROM partdist.raft_group_genesis WHERE group_id=%s', (gid,))
            for node in (1, 2, 3)}


def wait_for(predicate, seconds=35):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(.4)
    raise AssertionError('timed out waiting for proof: ' + repr(status()))


def digest(path):
    b = path.read_bytes()
    return {'sha256': hashlib.sha256(b).hexdigest(), 'size': len(b)}


result = {}
try:
    wait_for(lambda: sum(v[0] == 'leader' for v in status().values()) == 1)
    initial = status()
    leader = next(n for n, v in initial.items() if v[0] == 'leader')
    follower = next(n for n in (1, 2, 3) if n != leader)
    result.update(initial=initial, leader=leader, restart_follower=follower)
    for n in (1, 2, 3):
        assert q(n, 'SELECT partdist.pg_raft_cluster_uuid()')[0][0] == UUID
    gid = 990001
    payload = json.dumps(dict(group_id=gid, cluster_uuid=UUID, generation=gid+1,
                              placement_node=2, change_id=str(uuid.uuid4())))
    index = q(leader, "SELECT partdist.pg_raft_group_propose(0,'OP_GROUP_ALLOCATE',%s)",
              (payload,))[0][0]
    assert index > 0
    wait_for(lambda: all(proof(gid).values()))
    rows = row(gid)
    assert len({tuple(v[0]) for v in rows.values()}) == 1, rows
    result.update(first_index=index, first_payload=payload, first_rows=rows,
                  proof_before_restart=proof(gid), status_after_first=status())
    journal = ROOT / f'node{follower}' / 'pg_raft_durable_log.0'
    result['follower_journal_before_restart'] = digest(journal)
    subprocess.run([str(BIN / 'pg_ctl'), '-D', str(ROOT / f'node{follower}'),
                    '-m', 'fast', '-w', '-t', '60', 'stop'], check=True,
                   capture_output=True, text=True)
    subprocess.run([str(BIN / 'pg_ctl'), '-D', str(ROOT / f'node{follower}'),
                    '-l', str(ROOT / f'node{follower}' / 'server.log'),
                    '-w', '-t', '90', 'start'], check=True,
                   capture_output=True, text=True)
    wait_for(lambda: proof(gid)[follower])
    assert row(gid)[follower] == rows[follower]
    result['follower_journal_after_restart'] = digest(journal)
    result['proof_after_restart'] = proof(gid)
    result['status_after_restart'] = status()
    assert result['follower_journal_before_restart'] == result['follower_journal_after_restart']

    # A committed Raft entry outlives the leader's uncommitted SQL projection.
    # The persistent maintenance connection must reconstruct it automatically.
    pending_gid = 990002
    pending_payload = json.dumps(dict(group_id=pending_gid, cluster_uuid=UUID,
                                      generation=pending_gid+1, placement_node=3,
                                      change_id=str(uuid.uuid4())))
    prepared = 'v6_allocation_projection_rollback'
    with closing(connect(leader)) as c:
        c.autocommit = True
        with c.cursor() as cur:
            cur.execute('BEGIN')
            cur.execute("SELECT partdist.pg_raft_group_propose(0,'OP_GROUP_ALLOCATE',%s)",
                        (pending_payload,))
            pending_index = cur.fetchone()[0]
            assert pending_index > index
            cur.execute('PREPARE TRANSACTION %s', (prepared,))
            result['prepared_visible'] = q(leader,
                'SELECT gid FROM pg_prepared_xacts WHERE gid=%s', (prepared,))
            assert result['prepared_visible']
            cur.execute('ROLLBACK PREPARED %s', (prepared,))
    result['pending_index'] = pending_index
    result['proof_immediately_after_rollback'] = proof(pending_gid)
    wait_for(lambda: all(proof(pending_gid).values()))
    recovered = row(pending_gid)
    assert len({tuple(v[0]) for v in recovered.values()}) == 1, recovered
    result['recovered_rows'] = recovered
    result['proof_after_automatic_reconciliation'] = proof(pending_gid)
    result['final_status'] = status()
    result['result'] = 'pass'
except Exception as exc:
    result['result'] = 'fail'
    result['error'] = repr(exc)
    raise
finally:
    OUT.write_text(json.dumps(result, indent=2, sort_keys=True, default=str))
    print(OUT, flush=True)
