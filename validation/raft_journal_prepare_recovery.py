#!/usr/bin/env python3
"""Fresh disposable cluster: PREPARE/crash/ROLLBACK of a Raft proposal.

This exercises process crash recovery, not power loss. It does not prove a
business ParWAL transaction; that requires a separate VACU data test.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time

import psycopg2


FIXTURE = os.environ.get('SHARDPG_TEST_FIXTURE', 'v6')
if FIXTURE not in ('v7', 'v8'):
    raise SystemExit('Only the marked v7/v8 disposable fixtures are supported')
ROOT = Path('/work') / f'scale-e2e-{FIXTURE}'
PORT_BASE = 18731 if FIXTURE == 'v8' else 18631
MARKER = ROOT / 'DISPOSABLE-SCALE-FIXTURE'
BIN = Path('/work/pg-install/bin')
RUN_ID = os.environ.get('SHARDPG_TEST_RUN_ID', 'r2')
if not re.fullmatch(r'[a-zA-Z0-9_-]{1,32}', RUN_ID):
    raise SystemExit('Invalid test run identifier')
EVIDENCE = ROOT / f'journal-prepare-recovery-{RUN_ID}'
GID = f'scale-journal-prepare-probe-{RUN_ID}'

if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or
        not Path('/.dockerenv').exists() or
        os.geteuid() == 0 or ROOT.is_symlink() or
        os.uname().nodename != os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') or
        not MARKER.is_file() or MARKER.is_symlink() or
        MARKER.read_text().strip() != 'SHARDPG DISPOSABLE SCALE TEST ONLY' or
        EVIDENCE.exists()):
    raise SystemExit('Refusing: fresh disposable scale fixture required')
EVIDENCE.mkdir(mode=0o700)


def pg_ctl(node, *args, check=True):
    return subprocess.run([str(BIN / 'pg_ctl'), '-D', str(ROOT / f'node{node}'),
                           *args], check=check, capture_output=True, text=True)


def connect(node):
    conn = psycopg2.connect(host='127.0.0.1', port=PORT_BASE + node,
                            dbname='postgres', user='postgres', connect_timeout=5)
    conn.autocommit = True
    return conn


def query(conn, sql, args=()):
    with conn.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall() if cur.description else []


def status(node):
    with connect(node) as conn:
        return query(conn, 'SELECT state,current_term,leader_node_id,commit_index,last_applied '
                           'FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]


def digest(path):
    raw = path.read_bytes()
    return {'sha256': hashlib.sha256(raw).hexdigest(), 'size': len(raw)}


stopped = set()
connections = {}
txn = None
result = {}
try:
    deadline = time.monotonic() + 40
    while True:
        states = {n: status(n) for n in (1, 2, 3)}
        leaders = [n for n, state in states.items() if state[0] == 'leader']
        if len(leaders) == 1:
            break
        if time.monotonic() > deadline:
            raise RuntimeError(f'No unique leader: {states}')
        time.sleep(.3)
    leader = leaders[0]
    follower, offline = [n for n in (1, 2, 3) if n != leader]
    result.update(leader=leader, follower=follower, offline=offline,
                  initial={n: list(v) for n, v in states.items()})
    pg_ctl(offline, '-m', 'fast', '-w', 'stop')
    stopped.add(offline)
    connections[leader] = connect(leader)
    connections[follower] = connect(follower)
    txn = connect(leader)
    txn.autocommit = False
    query(txn, 'SET LOCAL statement_timeout=45000')
    index = query(txn, "SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
    result['index'] = index
    if index <= 0:
        raise RuntimeError('Proposal did not return a majority-confirmed index')
    sql = 'SELECT count(*) FROM partdist.raft_log WHERE group_id=0 AND log_index=%s'
    result['sql_rows_before_prepare'] = {
        'caller': query(txn, sql, (index,))[0][0],
        'other_local': query(connections[leader], sql, (index,))[0][0],
        'follower': query(connections[follower], sql, (index,))[0][0],
    }
    journal = ROOT / f'node{leader}' / 'pg_raft_durable_log.0'
    result['journal_before_prepare'] = digest(journal)
    query(txn, f"PREPARE TRANSACTION '{GID}'")
    txn.close()
    txn = None
    result['prepared'] = query(connections[leader],
                               'SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s',
                               (GID,))[0][0]
    connections[leader].close()
    connections[follower].close()
    connections.clear()
    pg_ctl(follower, '-m', 'fast', '-w', 'stop')
    stopped.add(follower)
    pg_ctl(leader, '-m', 'immediate', '-w', 'stop')
    stopped.add(leader)
    pg_ctl(leader, '-l', str(ROOT / f'node{leader}' / 'server.log'), '-w', 'start')
    stopped.remove(leader)
    result['after_restart'] = list(status(leader))
    result['journal_after_restart'] = digest(journal)
    conn = connect(leader)
    try:
        result['sql_rows_before_rollback_prepared'] = query(conn, sql, (index,))[0][0]
        query(conn, f"ROLLBACK PREPARED '{GID}'")
        result['sql_rows_after_rollback_prepared'] = query(conn, sql, (index,))[0][0]
    finally:
        conn.close()
    result['after_rollback_prepared'] = list(status(leader))
    result['journal_after_rollback_prepared'] = digest(journal)
    if result['after_restart'][0] == 'log_unavailable':
        raise AssertionError('Restart still reports log_unavailable')
    if result['journal_before_prepare'] != result['journal_after_restart']:
        raise AssertionError('Journal changed across restart before explicit recovery')
    if result['journal_after_restart'] != result['journal_after_rollback_prepared']:
        raise AssertionError('ROLLBACK PREPARED removed independent journal history')
    # The old SQL projection row is gone. Bring back the two peers and require
    # a fresh majority proposal to traverse the RDL prefix after this gap.
    for node in (follower, offline):
        pg_ctl(node, '-l', str(ROOT / f'node{node}' / 'server.log'), '-w', 'start')
        stopped.remove(node)
    deadline = time.monotonic() + 90
    while True:
        states = {n: status(n) for n in (1, 2, 3)}
        leaders = [n for n, state in states.items() if state[0] == 'leader']
        if len(leaders) == 1 and all(state[3] >= index and state[4] >= index
                                     for state in states.values()):
            break
        if time.monotonic() > deadline:
            raise AssertionError(f'RDL prefix did not converge after rollback: {states}')
        time.sleep(.25)
    with connect(leaders[0]) as conn:
        next_index = query(conn, "SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
    if next_index <= index:
        raise AssertionError(f'new majority proposal failed after rollback: {next_index}')
    deadline = time.monotonic() + 90
    while True:
        states = {n: status(n) for n in (1, 2, 3)}
        with connect(leader) as conn:
            healed = query(conn, sql, (index,))[0][0]
        if all(state[3] >= next_index and state[4] >= next_index
               for state in states.values()) and healed == 1:
            break
        if time.monotonic() > deadline:
            raise AssertionError(f'post-recovery commit/projection did not heal: {states}, row={healed}')
        time.sleep(.25)
    result['post_recovery'] = {'index': next_index,
                               'statuses': {str(n): list(v) for n, v in states.items()},
                               'original_sql_projection_healed': healed}
    print(json.dumps(result, indent=2, sort_keys=True), flush=True)
finally:
    (EVIDENCE / 'result.json').write_text(json.dumps(result, indent=2, sort_keys=True))
    if txn:
        txn.close()
    for conn in connections.values():
        conn.close()
    for node in (1, 2, 3):
        if pg_ctl(node, 'status', check=False).returncode != 0:
            proc = pg_ctl(node, '-l', str(ROOT / f'node{node}' / 'server.log'),
                          '-w', 'start', check=False)
            (EVIDENCE / f'restart-node{node}.log').write_text(proc.stdout + proc.stderr)
