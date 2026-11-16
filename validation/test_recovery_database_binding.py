"""Native pre-connect recovery binding on the disposable, data-free cluster.

No provider substitutions, forged bindings, or hand-edited Raft progress.
The missing-file cases are intentional faults on stopped node80 only; original
files are retained, restored and re-synced before the final restart.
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
NAME = os.environ.get('SHARDPG_RECOVERY_BIND_RUN', 'recovery-database-r1')
assert re.fullmatch(r'recovery-database-r[0-9]+', NAME)
OUT = ROOT / 'evidence' / NAME
DATA = {n: ROOT / f'cluster/control-bootstrap-r2/node{n}' for n in (1, 2, 3)}
DATA.update({n: ROOT / f'admission/node{n}' for n in (79, 80)})
PORTS = {1: 19371, 2: 19372, 3: 19373, 79: 19379, 80: 19380}
assert socket.gethostname() == '118ac2a4668c' and os.geteuid() == 999
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert not OUT.exists()
for data in DATA.values():
    # A debugger or process crash may leave a stale pid file. PostgreSQL's
    # normal startup owns its recovery; never remove that file in the test.
    assert subprocess.run([str(RUNTIME / 'bin/pg_ctl'), '-D', str(data), 'status'],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 3
assert ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0
OUT.mkdir()
REQUESTS = json.loads((ROOT / 'managed-database-onboarding/requests.json').read_text())['requests']
REQUESTS['80'] = json.loads((ROOT / 'managed-database-onboarding/node80-request.json').read_text())['request']
ENV = dict(os.environ, PGPASSFILE=str(ROOT / 'admission/pgpass'))
RESULT = {'passed': False, 'commands': [], 'queries': [], 'checks': {}, 'cleanup': []}
ATTEMPTED = set()
FAULT_BACKUPS = []
LOGS = {}


def save():
    temporary = OUT / 'result.tmp'
    temporary.write_text(json.dumps(RESULT, indent=2, default=str))
    temporary.replace(OUT / 'result.json')


def ctl(node, action, label):
    ATTEMPTED.add(node)
    args = [str(RUNTIME / 'bin/pg_ctl'), '-D', str(DATA[node]), '-w', '-t', '30']
    if action == 'start':
        LOGS[node] = OUT / f'{label}-server.log'
        args += ['-l', str(LOGS[node]), 'start']
    else:
        args += ['-m', 'fast', 'stop']
    item = {'label': label, 'args': args, 'started': time.time()}
    RESULT['commands'].append(item)
    save()
    with (OUT / f'{label}.log').open('x') as log:
        child = subprocess.run(args, stdout=log, stderr=subprocess.STDOUT, env=ENV, timeout=40)
    item['code'] = child.returncode
    save()
    assert child.returncode == 0, label


def query(node, sql, args=None):
    item = {'node': node, 'sql': sql, 'args': args}
    RESULT['queries'].append(item)
    save()
    conn = psycopg2.connect(host='127.0.0.1', port=PORTS[node], user='postgres', dbname='postgres',
        passfile=str(ROOT / 'admission/pgpass'), connect_timeout=5,
        options='-c statement_timeout=30000', application_name='test-recovery-database-binding')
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


def check_bound(node, label):
    proof = query(node, 'SELECT partdist.pg_raft_recovery_database_binding()')[0][0]
    assert proof['request'] == REQUESTS[str(node)], proof
    sql_proof = query(node, 'SELECT partdist.pg_raft_database_binding(%s::uuid)',
                      (REQUESTS[str(node)],))[0][0]
    assert proof == sql_proof
    assert query(node, 'SELECT count(*) FROM partdist.managed_database_identity') == [(1,)]
    assert query(node, 'SELECT count(*) FROM pg_prepared_xacts') == [(0,)]
    # Binding selection alone must not claim that physical recovery passed.
    assert query(node, 'SELECT partdist.demux_is_ready()') == [(False,)]
    end = time.monotonic() + 20
    while 'pg_partdist demux: fileset identity or recovery authorization is unavailable' not in LOGS[node].read_text():
        assert time.monotonic() < end, LOGS[node].read_text()[-4000:]
        time.sleep(.1)
    RESULT['checks'][label] = {'binding': proof, 'native_worker_connected_to_bound_database': True,
                             'data_recovery_ready': False}
    save()


def sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def restore_faults():
    for original, backup in reversed(FAULT_BACKUPS):
        assert not (original.parent / 'postmaster.pid').exists()
        assert not original.exists(), f'runtime recreated missing evidence: {original}'
        os.rename(backup, original)
        sync_directory(original.parent)
        sync_directory(backup.parent)
    FAULT_BACKUPS.clear()


try:
    RESULT['source_sha256'] = {f: hashlib.sha256((Path('/source') / f).read_bytes()).hexdigest()
        for f in ['pg-raft-src/src/raft_consensus.c', 'pg-raft-src/src/pg_raft.c',
                  'pg-partdist-src/include/shard_managed_database_protocol.h',
                  'validation/test_recovery_database_binding.py']}
    RESULT['runtime_sha256'] = hashlib.sha256((RUNTIME / 'lib/postgresql/pg_raft.so').read_bytes()).hexdigest()
    for node in DATA:
        ctl(node, 'start', f'initial-{node}')
        query(node, 'SET citus.enable_ddl_propagation=off; ' +
              Path('/source/pg-raft-src/sql/managed_database.sql').read_text())
        check_bound(node, f'initial-bound-{node}')
    # The new pre-connect reader uses the real control transition lock. Prove
    # that startup released it and that the actual five-voter group can still
    # elect and complete a fresh majority barrier, rather than only inspecting
    # binding records while the consensus service is stranded.
    end = time.monotonic() + 60
    while True:
        states = {n: query(n, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
                  for n in DATA}
        leaders = [n for n, state in states.items() if state and state['role'] == 'leader']
        if len(leaders) == 1 and all(state and state['phase'] == 'stable' and
                state['committed_voters'] == [1, 2, 3, 79, 80] for state in states.values()):
            leader = leaders[0]
            if query(leader, 'SELECT partdist.pg_raft_group_read_barrier(0,%s)',
                     (states[leader]['current_term'],))[0][0] > 0:
                RESULT['checks']['five_voter_fresh_barrier'] = states
                save()
                break
        assert time.monotonic() < end, states
        time.sleep(.2)
    try:
        query(80, 'SELECT partdist.pg_raft_database_binding(%s::uuid)', (str(uuid.uuid4()),))
        raise AssertionError('wrong request accepted')
    except psycopg2.Error as error:
        assert error.pgcode == '55000', error
        RESULT['checks']['wrong_request_rejected'] = True
    for node in reversed(DATA):
        ctl(node, 'stop', f'initial-stop-{node}')
    for label, names in [
        ('missing-rli-witness', ['pg_raft_local_incarnation.witness']),
        ('missing-hardstate-and-seen', ['pg_raft_hardstate', 'pg_raft_seen']),
    ]:
        for name in names:
            original = DATA[80] / name
            backup = OUT / f'{label}-{name}.original'
            os.rename(original, backup)
            sync_directory(original.parent)
            sync_directory(backup.parent)
            FAULT_BACKUPS.append((original, backup))
        ctl(80, 'start', label)
        state = query(80, 'SELECT partdist.pg_raft_recovery_database_binding()')[0][0]
        assert state == {'state': 'unavailable', 'data_ready': False}, state
        assert query(80, 'SELECT partdist.demux_is_ready()') == [(False,)]
        end = time.monotonic() + 15
        while 'pg_partdist demux: verified managed database binding is unavailable' not in LOGS[80].read_text():
            assert time.monotonic() < end
            time.sleep(.1)
        assert 'pg_partdist demux: fileset identity or recovery authorization is unavailable' not in LOGS[80].read_text()
        RESULT['checks'][label] = {'unknown_not_disabled': True, 'worker_refused_database_selection': True}
        ctl(80, 'stop', f'{label}-stop')
        restore_faults()
        ctl(80, 'start', f'{label}-restored')
        check_bound(80, f'{label}-restored-binding')
        ctl(80, 'stop', f'{label}-restored-stop')
    RESULT['passed'] = True
except BaseException as error:
    RESULT['error'] = repr(error)
    raise
finally:
    for node in sorted(ATTEMPTED, reverse=True):
        if (DATA[node] / 'postmaster.pid').exists():
            try:
                ctl(node, 'stop', f'cleanup-{node}')
                RESULT['cleanup'].append({'node': node, 'stopped': True})
            except BaseException as error:
                RESULT['cleanup'].append({'node': node, 'error': repr(error)})
                # A crashed worker can leave the postmaster in startup
                # recovery; fast shutdown may time out there. Stop only this
                # exact disposable postmaster before the subreaper exits.
                args = [str(RUNTIME / 'bin/pg_ctl'), '-D', str(DATA[node]),
                        '-m', 'immediate', '-w', '-t', '15', 'stop']
                child = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                       env=ENV, timeout=20)
                (OUT / f'cleanup-immediate-{node}.log').write_bytes(child.stdout)
                RESULT['cleanup'].append({'node': node, 'immediate_stop_code': child.returncode})
    if FAULT_BACKUPS:
        restore_faults()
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
