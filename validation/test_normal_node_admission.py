"""Resume normal node preparation/admission on the actual isolated base cluster.

The base's founding identities and Citus metadata have already been initialized
through their real APIs. This does not manufacture membership or replica data.
All servers are stopped and reaped on both success and failure.
"""
import ctypes
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import time

import psycopg2

ROOT = Path('/work/scale-e2e-v8/normal-current-afa936b')
BASE = ROOT / 'cluster/control-bootstrap-r2'
WORK = ROOT / 'admission'
RUNTIME = ROOT / 'runtime'
NAME = os.environ.get('SHARDPG_NORMAL_ADMISSION_RUN', 'normal-node-admission-r3')
assert re.fullmatch(r'normal-node-admission-r[0-9]+', NAME)
OUT = ROOT / 'evidence' / NAME
PORTS = {1: 19371, 2: 19372, 3: 19373}
NEW = WORK / 'node79'
assert socket.gethostname() == '118ac2a4668c' and os.geteuid() != 0
assert not OUT.exists() and (WORK / 'pgpass').is_file()
assert ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0
OUT.mkdir()
ENV = dict(os.environ, PGPASSFILE=str(WORK / 'pgpass'))
RESULT = {'passed': False, 'commands': [], 'cleanup': []}
STARTED = []


def save():
    (OUT / 'result.json').write_text(json.dumps(RESULT, indent=2, default=str))


def run(label, command, timeout=240):
    entry = {'label': label, 'command': command, 'started': time.time()}
    RESULT['commands'].append(entry)
    save()
    with (OUT / (label + '.log')).open('x') as log:
        p = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, env=ENV, timeout=timeout)
    entry['code'] = p.returncode
    entry['seconds'] = time.time() - entry['started']
    save()
    assert p.returncode == 0, label


def query(node, statement):
    c = psycopg2.connect(host='127.0.0.1', port=PORTS[node], user='postgres',
                          dbname='postgres', passfile=str(WORK / 'pgpass'), connect_timeout=10,
                          options='-c statement_timeout=30000')
    c.autocommit = True
    try:
        with c.cursor() as q:
            q.execute(statement)
            return q.fetchall()
    finally:
        c.close()


def start(node, data):
    STARTED.append((node, data))
    if not data.exists():
        return
    run(f'start-{node}', [str(RUNTIME / 'bin/pg_ctl'), '-D', str(data),
                        '-l', str(OUT / f'node{node}.log'), '-w', '-t', '30', 'start'], 40)


try:
    for node in PORTS:
        start(node, BASE / f'node{node}')
    end = time.monotonic() + 60
    while True:
        states = {n: query(n, 'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in PORTS}
        leaders = [n for n, s in states.items() if s['role'] == 'leader']
        RESULT['startup_states'] = states
        save()
        if (len(leaders) == 1 and all(s['phase'] == 'stable' and s['committed_voters'] == [1, 2, 3]
                for s in states.values()) and query(leaders[0], 'SELECT partdist.pg_raft_group_quorum_alive(0)') == [(True,)]):
            break
        assert time.monotonic() < end, 'base control quorum did not become ready'
        time.sleep(1)
    start(79, NEW)
    cli = ['python3', '/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py',
           '--coordinator-host', '127.0.0.1', '--coordinator-port', '19371', '--user', 'postgres',
           '--psql', str(RUNTIME / 'bin/psql'), '--timeout', '180', '--connect-timeout', '10']
    run('prepare-node', cli + ['prepare-node', '--host', '127.0.0.1', '--port', '19379',
        '--node-id', '79', '--node-name', 'edge79-normal', '--data-dir', str(NEW),
        '--pg-bin', str(RUNTIME / 'bin'), '--password-file', str(WORK / 'password'),
        '--allow-cidr', '127.0.0.1/32', '--listen-address', '127.0.0.1',
        '--tso-host', '127.0.0.1', '--tso-port', '19371',
        '--max-prepared-transactions', '100', '--max-worker-processes', '32', '--max-groups', '32'])
    add = ['add-node', '--host', '127.0.0.1', '--port', '19379', '--node-name', 'edge79-normal']
    run('add-precheck', cli + add + ['--check'])
    run('add-node', cli + add)
    run('add-repeat', cli + add)
    RESULT['passed'] = True
except BaseException as error:
    RESULT['error'] = repr(error)
    raise
finally:
    for node, data in reversed(STARTED):
        if not (data / 'postmaster.pid').exists():
            continue
        try:
            run(f'cleanup-{node}', [str(RUNTIME / 'bin/pg_ctl'), '-D', str(data),
                '-m', 'fast', '-w', '-t', '30', 'stop'], 40)
            RESULT['cleanup'].append({'node': node, 'stopped': True})
        except BaseException as error:
            RESULT['cleanup'].append({'node': node, 'error': repr(error)})
    end = time.monotonic() + 5
    while time.monotonic() < end:
        try:
            pid, status = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            break
        if pid == 0:
            time.sleep(.05)
    RESULT['all_postmasters_stopped'] = all(not (data / 'postmaster.pid').exists() for _, data in STARTED)
    save()
print(json.dumps({'passed': RESULT['passed'], 'evidence': str(OUT)}))
