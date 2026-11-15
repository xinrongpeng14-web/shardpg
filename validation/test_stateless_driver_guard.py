"""Check the driver's actual native-XID eligibility on running PostgreSQL.

This checks the production predicate used before handoff. It does not exercise
a sharded business COMMIT, migration, or native driver PREPARE recovery.
"""
import ctypes
import json
import os
from pathlib import Path
import socket
import subprocess
import time

import psycopg2

ROOT = Path('/work/scale-e2e-v8/normal-current-afa936b')
OUT = ROOT / 'evidence/stateless-driver-guard'
RUNTIME = ROOT / 'runtime'
BASE = ROOT / 'cluster/control-bootstrap-r2'
WORK = ROOT / 'admission'
DATA = {n: BASE / f'node{n}' for n in (1, 2, 3)}
DATA[79] = WORK / 'node79'
assert socket.gethostname() == '118ac2a4668c' and os.geteuid() != 0
assert not OUT.exists() and ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0
OUT.mkdir()
ENV = dict(os.environ, PGPASSFILE=str(WORK / 'pgpass'))
RESULT = {'passed': False, 'states': {}, 'cleanup': []}
STARTED = []


def save():
    (OUT / 'result.json').write_text(json.dumps(RESULT, indent=2, default=str))


def ctl(node, action):
    command = [str(RUNTIME / 'bin/pg_ctl'), '-D', str(DATA[node]), '-w', '-t', '30']
    command += ['-l', str(OUT / f'node{node}.log'), 'start'] if action == 'start' else ['-m', 'fast', 'stop']
    with (OUT / f'{action}-{node}.log').open('x') as log:
        p = subprocess.run(command, env=ENV, stdout=log, stderr=subprocess.STDOUT, timeout=40)
    assert p.returncode == 0, (node, action)


def status(cursor, label):
    cursor.execute('SELECT partdist.dtx_driver_protocol_status(),pg_current_xact_id_if_assigned()::text')
    value, xid = cursor.fetchone()
    RESULT['states'][label] = {'protocol': value, 'native_xid': xid}
    save()
    assert value['stateless_driver_ready'] is True
    assert value['driver_prepare_ready'] is False
    assert value['remote_commits_blocked'] is False
    return value, xid


connection = None
try:
    for node in DATA:
        STARTED.append(node)
        ctl(node, 'start')
    connection = psycopg2.connect(host='127.0.0.1', port=19371, user='postgres', dbname='postgres',
                                 passfile=str(WORK / 'pgpass'), connect_timeout=10,
                                 options='-c statement_timeout=30000')
    connection.autocommit = True
    with connection.cursor() as cursor:
        cursor.execute('CREATE TEMP TABLE stateless_driver_guard(k integer)')
        cursor.execute('BEGIN')
        value, xid = status(cursor, 'read_only_driver')
        assert xid is None and value['local_transaction_requires_prepare'] is False
        cursor.execute('INSERT INTO stateless_driver_guard VALUES (1)')
        value, xid = status(cursor, 'local_write')
        assert xid is not None and value['local_transaction_requires_prepare'] is True
        cursor.execute('ROLLBACK')
        cursor.execute('SELECT count(*) FROM stateless_driver_guard')
        assert cursor.fetchone() == (0,)
        value, xid = status(cursor, 'after_rollback')
        assert xid is None and value['local_transaction_requires_prepare'] is False
        cursor.execute('BEGIN')
        cursor.execute('CREATE TEMP TABLE stateless_driver_catalog_guard(k integer)')
        value, xid = status(cursor, 'catalog_write')
        assert xid is not None and value['local_transaction_requires_prepare'] is True
        cursor.execute('ROLLBACK')
    RESULT['passed'] = True
except BaseException as error:
    RESULT['error'] = repr(error)
    raise
finally:
    if connection is not None:
        connection.close()
    for node in reversed(STARTED):
        if not (DATA[node] / 'postmaster.pid').exists():
            continue
        try:
            ctl(node, 'stop')
            RESULT['cleanup'].append({'node': node, 'stopped': True})
        except BaseException as error:
            RESULT['cleanup'].append({'node': node, 'error': repr(error)})
    end = time.monotonic() + 5
    while time.monotonic() < end:
        try:
            pid, status_code = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            break
        if not pid:
            time.sleep(.05)
    RESULT['all_postmasters_stopped'] = all(not (data / 'postmaster.pid').exists() for data in DATA.values())
    save()
print(json.dumps({'passed': RESULT['passed'], 'evidence': str(OUT)}))
