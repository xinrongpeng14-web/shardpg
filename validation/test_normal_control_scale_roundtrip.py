"""Actual CLI prepare/add/remove roundtrip on the dedicated container.

Tests the control/metadata path with native initial DB_BIND, not business
replica migration. Keeps the test node and durable requests after any failure.
No peers/config/votes/progress/metadata are hand-edited by this fixture.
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
RUNTIME = ROOT / 'runtime'
NAME = os.environ.get('SHARDPG_NORMAL_SCALE_RUN', 'normal-control-scale-r1')
assert re.fullmatch(r'normal-control-scale-r[0-9]+', NAME)
OUT = ROOT / 'evidence' / NAME
DATA = {n: ROOT / f'cluster/control-bootstrap-r2/node{n}' for n in (1, 2, 3)}
DATA.update({n: ROOT / f'admission/node{n}' for n in (79, 80)})
BASE_NODES = tuple(DATA)
TARGET = int(os.environ.get('SHARDPG_SCALE_TEST_NODE', '81'))
assert TARGET in (81, 82)  # only these task-owned data directories
TARGET_PORT = 19300 + TARGET
DATA[TARGET] = ROOT / f'admission/node{TARGET}'
PORTS = {1: 19371, 2: 19372, 3: 19373, 79: 19379, 80: 19380, TARGET: TARGET_PORT}
assert socket.gethostname() == '118ac2a4668c' and os.geteuid() == 999
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert not OUT.exists()
assert ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0
OUT.mkdir()
WORK = ROOT / 'managed-database-onboarding'
INTENT = WORK / f'node{TARGET}-scale-request.json'
if not INTENT.exists():
    with INTENT.open('x') as file:
        json.dump({'database': json.loads((WORK / 'requests.json').read_text())['database'],
                   'binding_request': str(uuid.uuid4())}, file)
REQUEST = json.loads(INTENT.read_text())
ENV = dict(os.environ, PGPASSFILE=str(ROOT / 'admission/pgpass'))
RESULT = {'passed': False, 'commands': [], 'queries': [], 'checks': {}, 'cleanup': [], 'scope': __doc__}
ATTEMPTED = set()
CLI = ['python3', '/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py',
       '--coordinator-host', '127.0.0.1', '--coordinator-port', '19371', '--user', 'postgres',
       '--psql', str(RUNTIME / 'bin/psql'), '--timeout', '180', '--connect-timeout', '10']


def save():
    temporary = OUT / 'result.tmp'
    temporary.write_text(json.dumps(RESULT, indent=2, default=str))
    temporary.replace(OUT / 'result.json')


def command(label, args, timeout=240):
    item = {'label': label, 'args': args, 'started': time.time()}
    RESULT['commands'].append(item)
    save()
    with (OUT / f'{label}.log').open('x') as log:
        child = subprocess.run(args, stdout=log, stderr=subprocess.STDOUT, env=ENV, timeout=timeout)
    item['code'] = child.returncode
    item['seconds'] = time.time() - item['started']
    save()
    assert child.returncode == 0, label


def ctl(node, action, label):
    ATTEMPTED.add(node)
    args = [str(RUNTIME / 'bin/pg_ctl'), '-D', str(DATA[node]), '-w', '-t', '30']
    args += ['-l', str(OUT / f'{label}-server.log'), 'start'] if action == 'start' else ['-m', 'fast', 'stop']
    command(label, args, 40)


def query(node, sql, args=None):
    item = {'node': node, 'sql': sql, 'args': args}
    RESULT['queries'].append(item)
    save()
    conn = psycopg2.connect(host='127.0.0.1', port=PORTS[node], user='postgres', dbname='postgres',
        passfile=str(ROOT / 'admission/pgpass'), connect_timeout=5,
        options='-c statement_timeout=180000', application_name='test-normal-control-scale')
    conn.autocommit = True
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
        save()


def elected(label, expected):
    end = time.monotonic() + 75
    while True:
        states = {n: query(n, 'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in BASE_NODES}
        leaders = [n for n, state in states.items() if state and state['role'] == 'leader']
        if len(leaders) == 1 and all(state and (expected is None or (
                state['phase'] == 'stable' and state['committed_voters'] == expected))
                for state in states.values()):
            leader = leaders[0]
            if query(leader, 'SELECT partdist.pg_raft_group_read_barrier(0,%s)',
                     (states[leader]['current_term'],))[0][0] > 0:
                RESULT['checks'][label] = states
                save()
                return leader
        assert time.monotonic() < end, states
        time.sleep(.3)


def verify_removed(label):
    for node in BASE_NODES:
        registered = query(node, 'SELECT partdist.pg_raft_registered_node_identity(%s)', (TARGET,))[0][0]
        assert registered['state'] == 'retired', registered
        assert query(node, 'SELECT count(*) FROM partdist.node_map WHERE node_id=%s', (TARGET,)) == [(0,)]
        assert query(node, "SELECT count(*) FROM pg_dist_node WHERE nodename='127.0.0.1' AND nodeport=%s", (TARGET_PORT,)) == [(0,)]
        assert query(node, 'SELECT count(*) FROM pg_prepared_xacts') == [(0,)]
        assert query(node, 'SELECT count(*) FROM partdist.partition_map WHERE primary_node=%s OR %s=ANY(secondary_nodes)', (TARGET, TARGET)) == [(0,)]
    receipt = query(1, "SELECT partdist.node_removal_completed_endpoint('127.0.0.1',%s)", (TARGET_PORT,))[0][0]
    assert receipt['state'] == 'complete' and receipt['completed_retry'] and receipt['retired_endpoint_sealed'], receipt
    RESULT['checks'][label] = receipt
    save()


try:
    RESULT['source_sha256'] = {f: hashlib.sha256((Path('/source') / f).read_bytes()).hexdigest()
        for f in ['pg-raft-src/src/raft_consensus.c', 'pg-partdist-src/sql/node_removal.sql',
                  'pg-partdist-src/sql/pg_partdist--1.0.sql',
                  'pg-partdist-src/tools/shardpgctl/shardpgctl.py',
                  'validation/test_normal_control_scale_roundtrip.py']}
    RESULT['runtime_sha256'] = {n: hashlib.sha256((RUNTIME / f'lib/postgresql/{n}.so').read_bytes()).hexdigest()
                              for n in ['pg_raft', 'pg_partdist']}
    for node in BASE_NODES:
        ctl(node, 'start', f'initial-{node}')
        query(node, 'SET citus.enable_ddl_propagation=off; ' +
              Path('/source/pg-partdist-src/sql/node_removal.sql').read_text())
    elected('initial_fresh_leader', None)
    existing = query(1, "SELECT partdist.node_removal_completed_endpoint('127.0.0.1',%s)", (TARGET_PORT,))[0][0]
    # The product's persisted state decides which original request is resumed.
    # A completed retired incarnation must never be initialized or added again.
    if existing is None:
        pending_removal = query(1, "SELECT count(*) FROM partdist.node_removal_intent WHERE hostname='127.0.0.1' AND port=%s", (TARGET_PORT,))[0][0]
        if not pending_removal:
            ATTEMPTED.add(TARGET)
            command(f'prepare-node{TARGET}', CLI + ['prepare-node', '--host', '127.0.0.1', '--port', str(TARGET_PORT),
                '--node-id', str(TARGET), '--node-name', f'edge{TARGET}-scale-roundtrip', '--data-dir', str(DATA[TARGET]),
                '--pg-bin', str(RUNTIME / 'bin'), '--password-file', str(ROOT / 'admission/password'),
                '--allow-cidr', '127.0.0.1/32', '--listen-address', '127.0.0.1',
                '--tso-host', '127.0.0.1', '--tso-port', '19371',
                '--max-prepared-transactions', '100', '--max-worker-processes', '32', '--max-groups', '32'])
            add = ['add-node', '--host', '127.0.0.1', '--port', str(TARGET_PORT), '--node-name', f'edge{TARGET}-scale-roundtrip']
            command(f'add-node{TARGET}-check', CLI + add + ['--check'])
            command(f'add-node{TARGET}', CLI + add)
            command(f'add-node{TARGET}-repeat', CLI + add)
            leader = elected('six_voters_after_admission', list(BASE_NODES) + [TARGET])
            result = query(leader, 'SELECT partdist.pg_raft_control_bind_database(%s,%s::uuid,%s::uuid)',
                           (TARGET, REQUEST['database'], REQUEST['binding_request']))[0][0]
            assert result['state'] == 'control_committed', result
            end = time.monotonic() + 30
            while True:
                try:
                    proof = query(TARGET, 'SELECT partdist.install_managed_database_binding(%s::uuid)',
                                  (REQUEST['binding_request'],))[0][0]
                    break
                except psycopg2.Error as error:
                    assert error.pgcode == '55000' and time.monotonic() < end, error
                    time.sleep(.3)
            RESULT['checks'][f'native_db_binding_{TARGET}'] = proof
        elif DATA[TARGET].exists():
            ctl(TARGET, 'start', f'resume-node{TARGET}')
        removal = ['remove-node', '--host', '127.0.0.1', '--port', str(TARGET_PORT)]
        command(f'remove-node{TARGET}-check', CLI + removal + ['--check'])
        command(f'remove-node{TARGET}', CLI + removal)
    elif DATA[TARGET].exists():
        ctl(TARGET, 'start', f'completed-node{TARGET}')
    elected('five_voters_after_removal', [1, 2, 3, 79, 80])
    verify_removed('all_survivors_removed')
    command(f'remove-node{TARGET}-repeat', CLI + ['remove-node', '--host', '127.0.0.1', '--port', str(TARGET_PORT)])
    if (DATA[TARGET] / 'postmaster.pid').exists():
        ctl(TARGET, 'stop', f'stop-retired-node{TARGET}')
    command(f'remove-node{TARGET}-offline-repeat', CLI + ['remove-node', '--host', '127.0.0.1', '--port', str(TARGET_PORT)])
    for node in reversed(BASE_NODES):
        ctl(node, 'stop', f'stop-before-restart-{node}')
    for node in BASE_NODES:
        ctl(node, 'start', f'restart-{node}')
    ctl(TARGET, 'start', f'restart-retired-node{TARGET}')
    elected('five_voters_after_all_restarts', [1, 2, 3, 79, 80])
    seal = query(TARGET, 'SELECT partdist.pg_raft_node_retirement_status()')[0][0]
    assert seal['state'] == 'retired' and seal['node_id'] == TARGET
    RESULT['checks']['retired_restart_seal'] = seal
    verify_removed('removed_after_all_restarts')
    RESULT['passed'] = True
except BaseException as error:
    RESULT['error'] = repr(error)
    raise
finally:
    for node in sorted(ATTEMPTED, reverse=True):
        if not (DATA[node] / 'postmaster.pid').exists():
            continue
        try:
            ctl(node, 'stop', f'cleanup-{node}')
            RESULT['cleanup'].append({'node': node, 'stopped': True})
        except BaseException as error:
            RESULT['cleanup'].append({'node': node, 'error': repr(error)})
            args = [str(RUNTIME / 'bin/pg_ctl'), '-D', str(DATA[node]), '-m', 'immediate', '-w', '-t', '15', 'stop']
            child = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=ENV, timeout=20)
            (OUT / f'cleanup-immediate-{node}.log').write_bytes(child.stdout)
            RESULT['cleanup'].append({'node': node, 'immediate_stop_code': child.returncode})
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
