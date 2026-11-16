"""Exercise the production read barrier on the real four-node control group.

Only the known disposable container/data directories are allowed. This tests
current-quorum reads and administrative prefix export, not data-group physical
recovery, migration, or power loss. Historical term
commitment remains positive in a minority; the new barrier must not reuse it.
"""
import ctypes
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import time
import uuid

import psycopg2

ROOT = Path('/work/scale-e2e-v8/normal-current-afa936b')
BASE = ROOT / 'cluster/control-bootstrap-r2'
ADMISSION = ROOT / 'admission'
RUNTIME = ROOT / 'runtime'
NAME = os.environ.get('SHARDPG_READ_BARRIER_RUN', 'group-read-barrier-r1')
assert re.fullmatch(r'group-read-barrier-r[0-9]+', NAME)
RESUME = os.environ.get('SHARDPG_READ_BARRIER_RESUME')
assert RESUME is None or re.fullmatch(r'group-read-barrier-r[0-9]+', RESUME)
JOINT_FAULT = os.environ.get('SHARDPG_READ_BARRIER_JOINT_FAULT', '0')
assert JOINT_FAULT in ('0', '1')
OUT = ROOT / 'evidence' / NAME
DATA = {n: BASE / f'node{n}' for n in (1, 2, 3)}
DATA[79] = ADMISSION / 'node79'
PORTS = {1: 19371, 2: 19372, 3: 19373, 79: 19379}
assert socket.gethostname() == '118ac2a4668c' and os.geteuid() != 0
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert not OUT.exists() and all(not (p / 'postmaster.pid').exists() for p in DATA.values())
assert ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0  # reap orphaned PG children
OUT.mkdir()
ENV = dict(os.environ, PGPASSFILE=str(ADMISSION / 'pgpass'))
RESULT = {'passed': False, 'commands': [], 'queries': [], 'checks': {}, 'cleanup': []}
LIVE = set()
ATTEMPTED = set()


def save():
    temporary = OUT / 'result.tmp'
    temporary.write_text(json.dumps(RESULT, indent=2, default=str))
    temporary.replace(OUT / 'result.json')


def command(label, args):
    item = {'label': label, 'args': args, 'started': time.time()}
    RESULT['commands'].append(item)
    save()
    with (OUT / f'{label}.log').open('x') as log:
        child = subprocess.run(args, env=ENV, stdout=log, stderr=subprocess.STDOUT, timeout=45)
    item.update(code=child.returncode, seconds=time.time() - item['started'])
    save()
    assert child.returncode == 0, item


def start(node, label):
    ATTEMPTED.add(node)
    command(label, [str(RUNTIME / 'bin/pg_ctl'), '-D', str(DATA[node]),
                    '-l', str(OUT / f'node{node}.log'), '-w', '-t', '30', 'start'])
    LIVE.add(node)


def stop(node, label):
    command(label, [str(RUNTIME / 'bin/pg_ctl'), '-D', str(DATA[node]),
                    '-m', 'fast', '-w', '-t', '30', 'stop'])
    LIVE.discard(node)


def connect(node):
    conn = psycopg2.connect(host='127.0.0.1', port=PORTS[node], user='postgres',
        dbname='postgres', passfile=str(ADMISSION / 'pgpass'), connect_timeout=5,
        application_name='test-group-read-barrier', options='-c statement_timeout=30000')
    conn.autocommit = True
    return conn


def query(node, sql, args=None):
    item = {'node': node, 'sql': sql, 'args': args, 'started': time.time()}
    RESULT['queries'].append(item)
    save()
    conn = connect(node)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, args)
            item['rows'] = cur.fetchall() if cur.description else None
            return item['rows']
    except psycopg2.Error as error:
        item['error'] = {'sqlstate': error.pgcode, 'message': error.diag.message_primary}
        raise
    finally:
        conn.close()
        item['seconds'] = time.time() - item['started']
        save()


def stable(label, voters=(1, 2, 3, 79), observers=None, phase='stable'):
    end = time.monotonic() + 75
    while True:
        states = {n: query(n, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
                  for n in sorted(LIVE if observers is None else observers)}
        leaders = [n for n, s in states.items() if s and s['role'] == 'leader']
        if len(leaders) == 1 and all(s and s['phase'] == phase and
                s['committed_voters'] == list(voters) for s in states.values()):
            leader = leaders[0]
            term = states[leader]['current_term']
            floor = query(leader, 'SELECT partdist.pg_raft_group_read_barrier(0,%s)', (term,))[0][0]
            if floor > 0:
                RESULT['checks'][label] = {'states': states, 'leader': leader, 'floor': floor}
                save()
                return leader, term, floor
        assert time.monotonic() < end, states
        time.sleep(.5)


def membership(leader, name, args, label):
    """Retry the exact management request; never generate a replacement UUID."""
    end = time.monotonic() + 75
    while True:
        placeholders = ','.join(['%s'] * len(args))
        try:
            result = query(leader, f'SELECT partdist.pg_raft_control_{name}({placeholders})', args)[0][0]
        except psycopg2.Error as error:
            # Promotion independently waits for ordinary asynchronous apply
            # and learner catch-up. It must retain exactly the same UUID.
            if (name != 'promote_learner' or error.pgcode != '55000' or
                    not error.diag.message_primary.startswith('pg_raft: learner promotion is not ready:')):
                raise
            assert time.monotonic() < end, (name, args, str(error))
            time.sleep(.5)
            continue
        if result > 0:
            RESULT['checks'][label] = {'index': result, 'request': args[-1]}
            save()
            return result
        assert time.monotonic() < end, (name, args, result)
        time.sleep(.5)


def sql_restrictions(leader, term):
    conn = connect(leader)
    try:
        with conn.cursor() as cur:
            for label, setup, cleanup, expected in (
                    ('explicit_transaction', 'BEGIN', 'ROLLBACK', '25001'),
                    ('non_superuser', 'SET ROLE pg_read_all_data', 'RESET ROLE', '42501')):
                cur.execute(setup)
                try:
                    cur.execute('SELECT partdist.pg_raft_group_read_barrier(0,%s)', (term,))
                    raise AssertionError(f'{label} unexpectedly accepted')
                except psycopg2.Error as error:
                    RESULT['checks'][label] = {'sqlstate': error.pgcode}
                    assert error.pgcode == expected, error
                finally:
                    cur.execute(cleanup)
    finally:
        conn.close()
        save()


try:
    RESULT['fixture_sha256'] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    RESULT['joint_fault_enabled'] = JOINT_FAULT == '1'
    RESULT['source_sha256'] = hashlib.sha256(Path('/source/pg-raft-src/src/raft_consensus.c').read_bytes()).hexdigest()
    RESULT['runtime_library_sha256'] = hashlib.sha256((RUNTIME / 'lib/postgresql/pg_raft.so').read_bytes()).hexdigest()
    for node in DATA:
        start(node, f'start-{node}')
    # Install the real matching product DDL on each local database, without
    # propagating extension administration as a shardless business transaction.
    ddl = Path('/source/pg-raft-src/sql/control_term_barrier.sql').read_text()
    for node in DATA:
        query(node, 'SET citus.enable_ddl_propagation=off; ' + ddl)
    if RESUME:
        # A previous run stopped cleanly after learner admission but before
        # promotion. Resume its original recorded UUID through the product
        # API, never by editing voters/metadata or inventing another request.
        previous = json.loads((ROOT / 'evidence' / RESUME / 'result.json').read_text())
        promotion = [q for q in previous['queries']
                     if q['sql'] == 'SELECT partdist.pg_raft_control_promote_learner(%s,%s)'][-1]
        target, request = promotion['args']
        assert target == previous['removal_request']['node']
        RESULT['resumed_original_promotion'] = {'source': RESUME, 'target': target, 'request': request}
        save()
        end = time.monotonic() + 75
        while True:
            states = {n: query(n, 'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in DATA}
            leaders = [n for n, state in states.items() if state and state['role'] == 'leader']
            if len(leaders) == 1:
                current = states[leaders[0]]
                assert current['cluster_uuid'] == previous['checks']['initial_all_four']['states']['1']['cluster_uuid']
                assert set(current['committed_voters']).issubset(DATA)
                if query(leaders[0], 'SELECT partdist.pg_raft_group_read_barrier(0,%s)',
                         (current['current_term'],))[0][0] > 0:
                    break
            assert time.monotonic() < end, states
            time.sleep(.5)
        membership(leaders[0], 'promote_learner', (target, request), 'resume_original_promotion')
        membership(leaders[0], 'finalize', (request,), 'resume_original_final')
    leader, term, floor = stable('initial_all_four')
    followers = [n for n in DATA if n != leader]
    sql_restrictions(leader, term)
    assert query(leader, 'SELECT partdist.pg_raft_group_read_barrier(0,%s)', (term + 1,)) == [(0,)]
    assert query(followers[0], 'SELECT partdist.pg_raft_group_read_barrier(0,%s)', (term,)) == [(0,)]
    before = query(leader, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
    repeated = [query(leader, 'SELECT partdist.pg_raft_group_read_barrier(0,%s)', (term,))[0][0]
                for _ in range(5)]
    after = query(leader, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
    assert all(value >= floor for value in repeated)
    assert before['last_log_index'] == after['last_log_index'], (before, after)
    RESULT['checks']['repeat_no_new_log'] = {'before': before, 'after': after, 'floors': repeated}
    assert query(leader, 'SELECT partdist.pg_raft_control_prefix_evidence() IS NOT NULL') == [(True,)]

    stop(followers[0], 'one-follower-stop')
    leader, term, floor = stable('three_of_four')
    stop(followers[1], 'second-follower-stop')
    removal_target = followers[-1]
    removal_request = str(uuid.uuid4())
    RESULT['removal_request'] = {'node': removal_target, 'request': removal_request}
    save()
    historical = query(leader, 'SELECT partdist.pg_raft_control_term_barrier(%s)', (term,))[0][0]
    read = query(leader, 'SELECT partdist.pg_raft_group_read_barrier(0,%s)', (term,))[0][0]
    prefix = query(leader, 'SELECT partdist.pg_raft_control_prefix_evidence() IS NULL')[0][0]
    before = query(leader, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
    removal = query(leader, 'SELECT partdist.pg_raft_control_remove_voter(%s,%s::uuid)',
                    (removal_target, removal_request))[0][0]
    after = query(leader, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
    RESULT['checks']['minority_refused'] = {'historical_term_commit': historical,
        'fresh_read': read, 'administrative_prefix_absent': prefix,
        'membership_request_result': removal, 'before': before, 'after': after,
        'states': {n: query(n, 'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in sorted(LIVE)}}
    save()
    assert historical > 0 and read == 0 and prefix is True and removal == 0
    assert before['last_log_index'] == after['last_log_index']

    for node in followers[:2]:
        start(node, f'recover-{node}')
    old_leader, old_term, floor = stable('majority_recovered')
    # Continue the SAME removal UUID, through actual JOINT/FINAL, then readmit
    # the still-active identity as learner and promote it. This is exclusively
    # a control-membership test, not shardpgctl node retirement or data cleanup.
    membership(old_leader, 'remove_voter', (removal_target, removal_request), 'remove_joint_committed')
    joint = query(old_leader, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
    assert joint['phase'] == 'joint', joint
    assert query(old_leader, 'SELECT partdist.pg_raft_group_read_barrier(0,%s)', (old_term,))[0][0] > 0
    RESULT['checks']['joint_read_barrier'] = joint
    if JOINT_FAULT == '1':
        # New configuration has three voters, old configuration four. Keep
        # two NEW voters: a new-only majority must not satisfy the joint read
        # barrier or authorize FINAL without the old majority of three.
        other = next(n for n in DATA if n not in (old_leader, removal_target))
        for node in (removal_target, other):
            stop(node, f'joint-minority-stop-{node}')
        before = query(old_leader, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
        minority_read = query(old_leader, 'SELECT partdist.pg_raft_group_read_barrier(0,%s)', (old_term,))[0][0]
        minority_final = query(old_leader, 'SELECT partdist.pg_raft_control_finalize(%s::uuid)', (removal_request,))[0][0]
        after = query(old_leader, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
        RESULT['checks']['joint_one_sided_majority'] = {'live': sorted(LIVE), 'before': before,
            'after': after, 'read': minority_read, 'final': minority_final,
            'original_request': removal_request}
        save()
        assert len(LIVE) == 2 and removal_target not in LIVE
        assert minority_read == 0 and minority_final == 0
        assert before['last_log_index'] == after['last_log_index'] and after['phase'] == 'joint'
        for node in (removal_target, other):
            start(node, f'joint-majority-restart-{node}')
        old_leader, old_term, _ = stable('joint_majorities_recovered', phase='joint')

        # Persisted JOINT must survive a full clean cluster restart, followed
        # by election without its old leader. This exercises the actual RDL
        # configuration replay/checkpoint path, not a synthesized snapshot.
        previous_leader = old_leader
        for node in sorted(DATA, reverse=True):
            stop(node, f'joint-restart-stop-{node}')
        for node in DATA:
            if node != previous_leader:
                start(node, f'joint-restart-start-{node}')
        old_leader, old_term, _ = stable('joint_new_leader', phase='joint')
        assert old_leader != previous_leader
        start(previous_leader, 'joint-previous-leader-start')
        old_leader, old_term, _ = stable('joint_configuration_recovered', phase='joint')
        recovered = RESULT['checks']['joint_configuration_recovered']['states'][old_leader]
        assert (recovered['config_index'], recovered['config_term'], recovered['committed_new_voters']) == \
            (joint['config_index'], joint['config_term'], joint['committed_new_voters'])
    membership(old_leader, 'finalize', (removal_request,), 'remove_final_committed')
    remaining = [n for n in DATA if n != removal_target]
    old_leader, old_term, _ = stable('three_voter_configuration', remaining, remaining)
    membership(old_leader, 'add_learner', (removal_target, str(uuid.uuid4())), 'readmit_learner')
    promotion_request = str(uuid.uuid4())
    membership(old_leader, 'promote_learner', (removal_target, promotion_request), 'readmit_joint')
    assert query(old_leader, 'SELECT partdist.pg_raft_group_read_barrier(0,%s)', (old_term,))[0][0] > 0
    membership(old_leader, 'finalize', (promotion_request,), 'readmit_final')
    old_leader, old_term, _ = stable('all_four_readmitted')
    stop(old_leader, 'leader-stop')
    new_leader, new_term, new_floor = stable('leader_replaced')
    assert new_leader != old_leader and new_term > old_term
    assert query(new_leader, 'SELECT partdist.pg_raft_group_read_barrier(0,%s)', (old_term,)) == [(0,)]
    assert query(new_leader, 'SELECT partdist.pg_raft_control_prefix_evidence() IS NOT NULL') == [(True,)]
    start(old_leader, 'old-leader-restart')
    final_leader, final_term, _ = stable('old_leader_rejoined')
    assert final_leader == new_leader
    assert query(old_leader, 'SELECT partdist.pg_raft_group_read_barrier(0,%s)', (final_term,)) == [(0,)]
    for node in DATA:
        assert query(node, 'SELECT count(*) FROM pg_prepared_xacts') == [(0,)]
    RESULT['passed'] = True
except BaseException as error:
    RESULT['error'] = repr(error)
    raise
finally:
    for node in sorted(ATTEMPTED, reverse=True):
        if not (DATA[node] / 'postmaster.pid').exists():
            continue
        try:
            stop(node, f'cleanup-{node}')
            RESULT['cleanup'].append({'node': node, 'stopped': True})
        except BaseException as error:
            RESULT['cleanup'].append({'node': node, 'error': repr(error)})
    end = time.monotonic() + 5
    while time.monotonic() < end:
        try:
            pid, status = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            break
        if not pid:
            time.sleep(.05)
    RESULT['all_postmasters_stopped'] = all(not (p / 'postmaster.pid').exists() for p in DATA.values())
    save()
print(json.dumps({'passed': RESULT['passed'], 'evidence': str(OUT)}))
