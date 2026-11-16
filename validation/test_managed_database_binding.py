"""Real initial control DB_BIND and native transactional projection lifecycle.

Uses only the known disposable four-node cluster, which has no data groups.
This is initial enrollment, not an existing-data upgrade or migration test.
Persisted request UUIDs are reused after any partial/unknown previous attempt.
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
BASE = ROOT / 'cluster/control-bootstrap-r2'
WORK = ROOT / 'managed-database-onboarding'
NAME = os.environ.get('SHARDPG_DATABASE_BIND_RUN', 'database-binding-r1')
assert re.fullmatch(r'database-binding-r[0-9]+', NAME)
OUT = ROOT / 'evidence' / NAME
DATA = {n: BASE / f'node{n}' for n in (1, 2, 3)}
DATA[79] = ROOT / 'admission/node79'
PORTS = {1: 19371, 2: 19372, 3: 19373, 79: 19379}
BASE_NODES = tuple(DATA)
EXPAND = os.environ.get('SHARDPG_DB_BIND_EXPAND', '0') == '1'
if EXPAND:
    PORTS[80] = 19380
    if (ROOT / 'admission/node80').exists():
        DATA[80] = ROOT / 'admission/node80'
assert socket.gethostname() == '118ac2a4668c' and os.geteuid() != 0
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert not OUT.exists() and all(not (data / 'postmaster.pid').exists() for data in DATA.values())
assert ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0
OUT.mkdir()
WORK.mkdir(exist_ok=True)
if not (WORK / 'requests.json').exists():
    with (WORK / 'requests.json').open('x') as file:
        json.dump({'database': str(uuid.uuid4()), 'requests': {str(n): str(uuid.uuid4()) for n in DATA}}, file)
REQUESTS = json.loads((WORK / 'requests.json').read_text())
assert set(REQUESTS['requests']) == {str(n) for n in BASE_NODES}
ENV = dict(os.environ, PGPASSFILE=str(ROOT / 'admission/pgpass'))
RESULT = {'passed': False, 'requests': REQUESTS, 'commands': [], 'queries': [], 'checks': {}, 'cleanup': []}
ATTEMPTED = set()


def save():
    temporary = OUT / 'result.tmp'
    temporary.write_text(json.dumps(RESULT, indent=2, default=str))
    temporary.replace(OUT / 'result.json')


def ctl(node, action, label):
    ATTEMPTED.add(node)
    args = [str(RUNTIME / 'bin/pg_ctl'), '-D', str(DATA[node]), '-w', '-t', '30']
    args += ['-l', str(OUT / f'node{node}.log'), 'start'] if action == 'start' else ['-m', 'fast', 'stop']
    item = {'label': label, 'args': args, 'started': time.time()}
    RESULT['commands'].append(item)
    save()
    with (OUT / f'{label}.log').open('x') as log:
        child = subprocess.run(args, stdout=log, stderr=subprocess.STDOUT, env=ENV, timeout=40)
    item['code'] = child.returncode
    save()
    assert child.returncode == 0, label


def connect(node):
    conn = psycopg2.connect(host='127.0.0.1', port=PORTS[node], user='postgres', dbname='postgres',
        passfile=str(ROOT / 'admission/pgpass'), connect_timeout=5,
        options='-c statement_timeout=30000', application_name='test-managed-database-binding')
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


def elected(label, observers=None):
    end = time.monotonic() + 75
    while True:
        states = {n: query(n, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
                  for n in (DATA if observers is None else observers)}
        leaders = [n for n, s in states.items() if s and s['role'] == 'leader']
        if len(leaders) == 1 and all(s and s['phase'] == 'stable' and
                s['committed_voters'] in ([1, 2, 3, 79], [1, 2, 3, 79, 80]) for s in states.values()):
            leader = leaders[0]
            if query(leader, 'SELECT partdist.pg_raft_group_read_barrier(0,%s)',
                     (states[leader]['current_term'],))[0][0] > 0:
                RESULT['checks'][label] = states
                save()
                return leader
        assert time.monotonic() < end, states
        time.sleep(.5)


def binding(node):
    return query(node, 'SELECT partdist.pg_raft_database_binding(%s::uuid)',
                 (REQUESTS['requests'][str(node)],))[0][0]


try:
    RESULT['source_sha256'] = {name: hashlib.sha256((Path('/source') / name).read_bytes()).hexdigest()
        for name in ['pg-raft-src/src/raft_consensus.c', 'pg-partdist-src/src/shard_managed_database.c',
                     'pg-raft-src/src/raft_control_prefix.c', 'pg-raft-src/src/raft_local_incarnation.c',
                     'pg-raft-src/sql/managed_database.sql',
                     'validation/test_managed_database_binding.py']}
    for node in DATA:
        ctl(node, 'start', f'start-{node}')
    sql = Path('/source/pg-raft-src/sql/managed_database.sql').read_text()
    for node in DATA:
        query(node, 'SET citus.enable_ddl_propagation=off; ' + sql)
        query(node, 'SET citus.enable_ddl_propagation=off; ' +
              Path('/source/pg-partdist-src/sql/node_admission.sql').read_text())
    leader = elected('initial', BASE_NODES)
    # The actual server retains an OFD read lock after its probe statement
    # commits. Verify that a cooperating RLI writer cannot acquire its POSIX
    # write lock, and that closing the protocol connection releases the scope.
    probe_connection = connect(79)
    lock_program = """import fcntl,os,sys
fd=os.open(sys.argv[1],os.O_RDWR)
try:
 try:
  fcntl.lockf(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
  print('available')
 except BlockingIOError:
  print('blocked')
finally:
 os.close(fd)
"""
    def lock_status():
        return subprocess.check_output(['python3', '-c', lock_program,
            str(DATA[79] / 'pg_raft_local_incarnation.lock')], text=True, timeout=5).strip()
    try:
        with probe_connection.cursor() as cur:
            cur.execute('SELECT partdist.pg_raft_database_bind_probe(%s::uuid,%s::uuid)',
                        (REQUESTS['requests']['79'], REQUESTS['database']))
            RESULT['checks']['probe_scope'] = cur.fetchone()[0]
            assert lock_status() == 'blocked'
    finally:
        probe_connection.close()
    end = time.monotonic() + 5
    while lock_status() == 'blocked':
        assert time.monotonic() < end
        time.sleep(.05)
    RESULT['checks']['probe_scope_released'] = True
    for node in BASE_NODES:
        req = REQUESTS['requests'][str(node)]
        value = query(leader, 'SELECT partdist.pg_raft_control_bind_database(%s,%s::uuid,%s::uuid)',
                      (node, REQUESTS['database'], req))[0][0]
        assert value['state'] == 'control_committed' and value['data_ready'] is False, value
        original_index = value['control_index']
        repeat = query(leader, 'SELECT partdist.pg_raft_control_bind_database(%s,%s::uuid,%s::uuid)',
                       (node, REQUESTS['database'], req))[0][0]
        assert repeat['control_index'] == original_index and repeat['historical'] is True
        end = time.monotonic() + 45
        while True:
            try:
                proof = binding(node)
                break
            except psycopg2.Error as error:
                assert error.pgcode == '55000' and time.monotonic() < end, error
                time.sleep(.5)
        assert proof['database'] == REQUESTS['database'] and proof['control_index'] == original_index
        RESULT['checks'][f'bound-{node}'] = proof
        before = query(node, 'SELECT row_to_json(i) FROM partdist.managed_database_identity i')
        conn = connect(node)
        try:
            with conn.cursor() as cur:
                cur.execute('BEGIN')
                cur.execute('SELECT partdist.install_managed_database_binding(%s::uuid)', (req,))
                assert cur.fetchone()[0] == proof
                cur.execute('ROLLBACK')
        finally:
            conn.close()
        assert query(node, 'SELECT row_to_json(i) FROM partdist.managed_database_identity i') == before
        assert binding(node) == proof
        installed = query(node, 'SELECT partdist.install_managed_database_binding(%s::uuid)', (req,))[0][0]
        assert installed == proof
        assert query(node, 'SELECT count(*) FROM partdist.managed_database_identity') == [(1,)]

    # A conflicting caller cannot silently create another binding or extend
    # the log. Original committed retries remain independent of SQL row state.
    before = query(leader, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
    try:
        query(leader, 'SELECT partdist.pg_raft_control_bind_database(%s,%s::uuid,%s::uuid)',
              (79, REQUESTS['database'], str(uuid.uuid4())))
        raise AssertionError('conflicting binding request accepted')
    except psycopg2.Error as error:
        assert error.pgcode == '23505', error
    after = query(leader, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
    assert before['last_log_index'] == after['last_log_index']
    RESULT['checks']['conflict_no_append'] = {'before': before, 'after': after}
    if EXPAND:
        new = ROOT / 'admission/node80'
        DATA[80] = new
        ATTEMPTED.add(80)
        request_file = WORK / 'node80-request.json'
        if not request_file.exists():
            with request_file.open('x') as file:
                json.dump({'database': REQUESTS['database'], 'request': str(uuid.uuid4())}, file)
        new_request = json.loads(request_file.read_text())
        assert new_request['database'] == REQUESTS['database']
        REQUESTS['requests']['80'] = new_request['request']
        cli = ['python3', '/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py',
            '--coordinator-host', '127.0.0.1', '--coordinator-port', '19371', '--user', 'postgres',
            '--psql', str(RUNTIME / 'bin/psql'), '--timeout', '180', '--connect-timeout', '10']
        def cli_run(label, args):
            command = cli + args
            item = {'label': label, 'args': command, 'started': time.time()}
            RESULT['commands'].append(item)
            save()
            with (OUT / f'{label}.log').open('x') as log:
                process = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, env=ENV, timeout=240)
            item['code'] = process.returncode
            save()
            assert process.returncode == 0, label
        cli_run('prepare-node80', ['prepare-node', '--host', '127.0.0.1', '--port', '19380',
            '--node-id', '80', '--node-name', 'edge80-db-binding', '--data-dir', str(new),
            '--pg-bin', str(RUNTIME / 'bin'), '--password-file', str(ROOT / 'admission/password'),
            '--allow-cidr', '127.0.0.1/32', '--listen-address', '127.0.0.1',
            '--tso-host', '127.0.0.1', '--tso-port', '19371',
            '--max-prepared-transactions', '100', '--max-worker-processes', '32', '--max-groups', '32'])
        add = ['add-node', '--host', '127.0.0.1', '--port', '19380', '--node-name', 'edge80-db-binding']
        cli_run('add-node80-preflight', add + ['--check'])
        cli_run('add-node80', add)
        cli_run('add-node80-repeat', add)
        leader = elected('after_node80_admission')
        try:
            query(leader, 'SELECT partdist.pg_raft_control_bind_database(%s,%s::uuid,%s::uuid)',
                  (80, REQUESTS['database'], REQUESTS['requests']['1']))
            raise AssertionError('global parent UUID reuse accepted')
        except psycopg2.Error as error:
            assert error.pgcode == '23505', error
        prefix = bytes(query(leader, 'SELECT partdist.pg_raft_control_prefix_evidence()')[0][0])
        for stage in ('initial-history', 'disabled-genesis'):
            digest = bytearray(hashlib.sha256(b'shardpg/dbbind/v1' + uuid.UUID(REQUESTS['requests']['1']).bytes +
                uuid.UUID(REQUESTS['database']).bytes + (80).to_bytes(4, 'big') + stage.encode()).digest()[:16])
            digest[6] = (digest[6] & 15) | 0x80
            digest[8] = (digest[8] & 63) | 0x80
            assert str(uuid.UUID(bytes=bytes(digest))).encode() not in prefix
        RESULT['checks']['global_parent_conflict_no_children'] = True
        value = query(leader, 'SELECT partdist.pg_raft_control_bind_database(%s,%s::uuid,%s::uuid)',
                      (80, REQUESTS['database'], new_request['request']))[0][0]
        assert value['state'] == 'control_committed' and value['data_ready'] is False, value
        if not value.get('historical'):
            assert 0 < value['history_anchor_index'] < value['feature_genesis_index'] < value['control_index']
        end = time.monotonic() + 45
        while True:
            try:
                proof = binding(80)
                break
            except psycopg2.Error as error:
                assert error.pgcode == '55000' and time.monotonic() < end, error
                time.sleep(.5)
        assert proof['control_index'] == value['control_index']
        assert query(80, 'SELECT partdist.install_managed_database_binding(%s::uuid)',
                     (new_request['request'],))[0][0] == proof
        RESULT['checks']['bound-80'] = proof
    for node in reversed(DATA):
        ctl(node, 'stop', f'normal-stop-{node}')
    for node in DATA:
        ctl(node, 'start', f'normal-restart-{node}')
    elected('after_restart')
    for node in DATA:
        assert binding(node) == RESULT['checks'][f'bound-{node}']
        assert query(node, 'SELECT count(*) FROM partdist.managed_database_identity') == [(1,)]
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
            ctl(node, 'stop', f'cleanup-{node}')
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
    RESULT['all_postmasters_stopped'] = all(not (data / 'postmaster.pid').exists() for data in DATA.values())
    save()
print(json.dumps({'passed': RESULT['passed'], 'evidence': str(OUT)}))
