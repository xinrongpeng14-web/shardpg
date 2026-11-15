"""Real three-node control bootstrap and normal restart, in the disposable container.

This is a startup regression test, not expansion/migration acceptance. Every
postmaster belongs to this run, is stopped in finally, and is reaped by this
process rather than inherited by the container's non-reaping sleep PID 1.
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


ROOT = Path('/work/scale-e2e-v8')
RUN = ROOT / 'normal-current-afa936b'
RUNTIME = RUN / 'runtime'
NAME = os.environ.get('SHARDPG_CONTROL_BOOTSTRAP_RUN', 'control-bootstrap')
assert re.fullmatch(r'control-bootstrap(?:-[a-z0-9]+)?', NAME)
WORK = RUN / 'cluster' / NAME
OUT = RUN / 'evidence' / NAME
PORTS = {1: 19371, 2: 19372, 3: 19373}

assert os.geteuid() != 0 and socket.gethostname() == '118ac2a4668c'
assert (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert WORK.parent.is_dir() and RUNTIME.is_dir() and not WORK.exists() and not OUT.exists()
assert ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) == 0  # child subreaper
OUT.mkdir()
WORK.mkdir()
SOCKET = WORK / 'socket'
SOCKET.mkdir()
CERT = WORK / 'certificate'
CERT.mkdir()
RESULT = {'passed': False, 'commands': [], 'queries': [], 'cleanup': []}
ATTEMPTED = set()


def save():
    tmp = OUT / 'result.tmp'
    tmp.write_text(json.dumps(RESULT, indent=2, default=str))
    tmp.replace(OUT / 'result.json')


def run(label, command, timeout=90):
    entry = {'label': label, 'command': command, 'started': time.time()}
    RESULT['commands'].append(entry)
    save()
    with (OUT / (label + '.log')).open('x') as log:
        process = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, timeout=timeout)
    entry['code'] = process.returncode
    entry['seconds'] = time.time() - entry['started']
    save()
    assert process.returncode == 0, label
    return (OUT / (label + '.log')).read_text()


def query(node, statement):
    entry = {'node': node, 'sql': statement}
    RESULT['queries'].append(entry)
    save()
    conn = psycopg2.connect(host=str(SOCKET), port=PORTS[node], user='postgres',
                            dbname='postgres', connect_timeout=5,
                            options='-c statement_timeout=30000',
                            application_name='normal-control-bootstrap')
    conn.autocommit = True
    try:
        with conn.cursor() as cursor:
            cursor.execute(statement)
            entry['rows'] = cursor.fetchall() if cursor.description else None
            return entry['rows']
    except psycopg2.Error as error:
        entry['error'] = {'state': error.pgcode, 'message': error.diag.message_primary}
        raise
    finally:
        conn.close()
        save()


def start(node, label):
    ATTEMPTED.add(node)
    run(label, [str(RUNTIME / 'bin/pg_ctl'), '-D', str(WORK / f'node{node}'),
                '-l', str(OUT / f'node{node}.log'), '-w', '-t', '40', 'start'], timeout=50)


def stop(node, label):
    run(label, [str(RUNTIME / 'bin/pg_ctl'), '-D', str(WORK / f'node{node}'),
                '-m', 'fast', '-w', '-t', '40', 'stop'], timeout=50)


def elected(label):
    end = time.monotonic() + 90
    while True:
        states = {n: query(n, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
                  for n in PORTS}
        leaders = [n for n, s in states.items() if s['role'] == 'leader']
        if (len(leaders) == 1 and all(s['phase'] == 'stable' and
                s['committed_voters'] == [1, 2, 3] and
                s['role'] in ('leader', 'follower') for s in states.values())):
            RESULT[label] = states
            save()
            return
        assert time.monotonic() < end, states
        time.sleep(1)


try:
    cluster = str(uuid.uuid4())
    identities = {}
    for node, port in PORTS.items():
        data = WORK / f'node{node}'
        run(f'init-{node}', [str(RUNTIME / 'bin/pg_raft_initdb'), '--pg-bin', str(RUNTIME / 'bin'),
            '--node-id', str(node), '--cluster-uuid', cluster, '--bootstrap-voters', '1,2,3',
            '-D', str(data), '--', '-U', 'postgres', '--no-locale', '--encoding=UTF8', '--auth=trust'])
        text = run(f'control-{node}', [str(RUNTIME / 'bin/pg_controldata'), str(data)])
        sid = re.search(r'^Database system identifier:\s*(\d+)\s*$', text, re.M).group(1)
        identities[node] = (sid, str(uuid.uuid4()))
        RESULT.setdefault('initialized_files', {})[node] = {
            name: hashlib.sha256((data / name).read_bytes()).hexdigest()
            for name in ('pg_raft_seen', 'pg_raft_hardstate', 'pg_raft_durable_log.0')}
        peers = ','.join(f'{n}@127.0.0.1:{p}' for n, p in PORTS.items())
        with (data / 'postgresql.conf').open('a') as config:
            config.write(f"""
listen_addresses='127.0.0.1'
port={port}
unix_socket_directories='{SOCKET}'
shared_preload_libraries='citus,pg_partdist,pg_raft'
shared_buffers='32MB'
max_connections=60
max_worker_processes=32
max_prepared_transactions=100
fsync=on
full_page_writes=on
pg_raft.node_id={node}
pg_raft.raft_enabled=on
pg_raft.peers='{peers}'
pg_raft.coordinator_node_id=1
pg_raft.max_groups=32
pg_raft.election_timeout_ms=3000
pg_partdist.tso_master={'on' if node == 1 else 'off'}
pg_partdist.tso_conninfo='host=127.0.0.1 port={PORTS[1]} dbname=postgres user=postgres'
shardpg.first_shard_coordinator=on
citus.recover_2pc_interval=-1
""")
    members = ','.join(f'{n}:{sid}:{inc}' for n, (sid, inc) in identities.items())
    run('certificate', [str(RUNTIME / 'bin/pg_raft_node_genesis'), 'create', str(CERT), cluster, members])
    for node, (sid, inc) in identities.items():
        run(f'certificate-{node}', [str(RUNTIME / 'bin/pg_raft_node_genesis'), 'install',
                                  str(WORK / f'node{node}'), str(CERT), str(node), sid, inc])
        start(node, f'start-{node}')
    for node in PORTS:
        query(node, 'CREATE EXTENSION citus')
        query(node, 'SET citus.enable_ddl_propagation=off; CREATE EXTENSION pg_partdist')
        query(node, 'SET citus.enable_ddl_propagation=off; CREATE EXTENSION pg_raft')
    elected('first_start')
    for node in reversed(PORTS):
        stop(node, f'normal-stop-{node}')
    for node in PORTS:
        start(node, f'normal-restart-{node}')
    elected('normal_restart')
    RESULT['passed'] = True
except BaseException as error:
    RESULT['error'] = repr(error)
    raise
finally:
    for node in sorted(ATTEMPTED, reverse=True):
        data = WORK / f'node{node}'
        if not (data / 'postmaster.pid').exists():
            continue
        try:
            stop(node, f'cleanup-{node}')
            RESULT['cleanup'].append({'node': node, 'stopped': True})
        except BaseException as error:
            RESULT['cleanup'].append({'node': node, 'error': repr(error)})
    reaped = []
    end = time.monotonic() + 5
    while time.monotonic() < end:
        try:
            pid, status = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            break
        if pid:
            reaped.append({'pid': pid, 'status': status})
        else:
            time.sleep(.05)
    RESULT['reaped'] = reaped
    RESULT['all_postmasters_stopped'] = all(not (WORK / f'node{n}/postmaster.pid').exists() for n in PORTS)
    save()
print(json.dumps({'passed': RESULT['passed'], 'evidence': str(OUT)}))
