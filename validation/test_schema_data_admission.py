"""Restart actual committed empty-schema fixture, then use public onboarding.

No votes, peers, routes, capability values, physical files or catalog rows are
manufactured. All admission effects must come from production commands.
"""
import argparse
import ctypes
import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import socket
import struct
import subprocess
import time
import traceback

import psycopg2

p = argparse.ArgumentParser()
p.add_argument('--fixture', required=True)
p.add_argument('--build', required=True)
p.add_argument('--run', required=True)
p.add_argument('--followers', action='store_true')
a = p.parse_args()
assert re.fullmatch(r'schema-native-r[0-9]+', a.fixture)
assert re.fullmatch(r'driver-replay-r[0-9]+', a.build)
assert re.fullmatch(r'schema-admit-r[0-9]+', a.run)
assert socket.gethostname() == '118ac2a4668c'
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0
base = Path('/work/scale-e2e-v8/normal-current-afa936b')
prefix = base/'driver-kernel-r5/install'
fixture = base/a.fixture
prior = json.loads((fixture/'result.json').read_text())
build = json.loads((base/a.build/'result.json').read_text())
assert prior['passed'] and prior['source_unchanged'] and not any(prior['cleanup'].values())
assert build['passed']
for path, digest in build['artifacts'].items():
    assert hashlib.sha256(Path(path).read_bytes()).hexdigest() == digest
ports = {1: 19371, 2: 19372, 3: 19373, 79: 19379, 80: 19380}
data = {n: fixture/f'node{n}' for n in ports}
for directory in data.values():
    assert directory.is_dir() and not (directory/'postmaster.pid').exists()
root = base/a.run
assert not root.exists()
root.mkdir()
account = pwd.getpwnam('postgres')
os.chown(root, account.pw_uid, account.pw_gid)
passfile = base/'admission/pgpass'
result = {'passed': False, 'scope': __doc__, 'fixture': a.fixture,
          'build': a.build, 'queries': [], 'commands': [], 'steps': []}
started = set()
connections = {}
(root/'test-script.py').write_bytes(Path(__file__).read_bytes())


def save():
    (root/'result.json').write_text(json.dumps(result, indent=2, default=str))


def processes():
    found = {'postgres': [], 'zombies': []}
    for f in Path('/proc').glob('[0-9]*/status'):
        try:
            status = f.read_text(); name = (f.parent/'comm').read_text().strip()
        except FileNotFoundError: continue
        if name == 'postgres': found['postgres'].append(int(f.parent.name))
        if 'State:\tZ' in status: found['zombies'].append(int(f.parent.name))
    return found


assert not any(processes().values()), processes()


def run(argv, label, check=True):
    argv = ['runuser', '-u', 'postgres', '--']+list(map(str, argv))
    r = subprocess.run(argv, capture_output=True, text=True, timeout=45,
                       env=dict(os.environ, PGPASSFILE=str(passfile)))
    (root/(label+'.stdout')).write_text(r.stdout)
    (root/(label+'.stderr')).write_text(r.stderr)
    result['commands'].append({'label': label, 'argv': argv, 'returncode': r.returncode})
    save()
    if check: assert r.returncode == 0, (label, r.stderr[-3000:])
    return r


def query(n, sql, params=None):
    item = {'node': n, 'sql': sql, 'parameters': params}
    result['queries'].append(item)
    try:
        with connections[n].cursor() as c:
            c.execute(sql, params)
            item['rows'] = c.fetchall() if c.description else None
            return item['rows']
    except psycopg2.Error as e:
        item['error'] = {'sqlstate': e.pgcode, 'primary': e.diag.message_primary,
                         'detail': e.diag.message_detail, 'hint': e.diag.message_hint}
        raise
    finally: save()


try:
    for n in ports:
        log = root/f'node{n}.log'; log.touch(); os.chown(log, account.pw_uid, account.pw_gid)
        options = ' '.join(['-c data_directory='+str(data[n]), '-c port='+str(ports[n]),
            '-c listen_addresses=127.0.0.1', '-c shared_preload_libraries=citus,pg_partdist,pg_raft',
            '-c dynamic_library_path='+str(prefix/'lib/postgresql'),
            '-c unix_socket_directories='+str(fixture/'socket'), '-c logging_collector=off',
            '-c external_pid_file='+str(root/f'node{n}.pid')])
        started.add(n)
        run([prefix/'bin/pg_ctl', '-D', data[n], '-l', log, '-o', options, '-w', '-t', '30', 'start'], f'start-{n}')
        c = psycopg2.connect(host='127.0.0.1', port=ports[n], user='postgres', dbname='postgres',
            passfile=str(passfile), connect_timeout=5, options='-c statement_timeout=30000')
        c.autocommit = True; connections[n] = c
        assert query(n, 'SHOW data_directory') == [(str(data[n]),)]
        assert query(n, 'SHOW shardpg.first_shard_coordinator') == [('on',)]
        query(n, 'SET citus.override_table_visibility=off')
        rows = query(n, 'SELECT request::text,shard_id,relation_oid,relfilenumber,creation_xid::text,authorization_frame '
                        'FROM partdist.shardpg_schema_creation_receipt ORDER BY shard_id')
        assert json.loads(json.dumps(rows, default=str)) == prior['physical_receipts'][str(n)], (n, rows)
        assert query(n, 'SELECT count(*) FROM pg_prepared_xacts') == [(0,)]
    result['empty_schema_receipts_recovered_after_normal_restart'] = True
    deadline = time.monotonic()+75
    while True:
        status = {n: query(n, 'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in ports}
        leaders = [n for n, s in status.items() if s and s['role'] == 'leader']
        if len(leaders) == 1 and all(s and s['phase'] == 'stable' and s['committed_voters'] == list(ports) for s in status.values()): break
        assert time.monotonic() < deadline, status
        time.sleep(.3)
    for n in ports:
        query(n, 'BEGIN'); query(n, 'SET LOCAL citus.enable_ddl_propagation=off')
        query(n, Path('/source/pg-partdist-src/sql/onboarding_prepare.sql').read_text())
        query(n, 'COMMIT')
    operation = query(1, "SELECT operation_id::text FROM partdist.shardpg_onboarding_operation WHERE table_oid='customer'::regclass")[0][0]
    result['original_operation'] = operation
    last_unconfirmed = None
    same_unconfirmed = 0
    for attempt in range(80 if a.followers else 20):
        rows = query(1, 'SELECT * FROM shardpg.resume_table_onboarding(%s)', (operation,))
        result['steps'].append({'attempt': attempt, 'rows': rows})
        observed = query(1, "SELECT partdist.shardpg_onboarding_status('customer'::regclass)")[0][0]
        result['onboarding'] = observed; save()
        if all(s['stage'] == 'placement_admitted' and s['outcome'] == 'confirmed' for s in observed['shards']):
            result['initial_data_groups_admitted'] = True
            if not a.followers: break
        if a.followers and observed['state'] in ('activation_authorized', 'active'):
            result['followers_completed'] = True
            break
        combined = json.dumps(rows)
        if any(word in combined for word in ['unknown', 'failed', 'unavailable']):
            result.setdefault('first_unconfirmed', {'attempt': attempt, 'rows': rows})
            same_unconfirmed = same_unconfirmed+1 if combined == last_unconfirmed else 1
            last_unconfirmed = combined
            if same_unconfirmed >= 3:
                raise AssertionError('Same production stage remains unconfirmed after idempotent retries: '+combined)
        time.sleep(.3)
    assert result.get('initial_data_groups_admitted'), result.get('onboarding')
    if not a.followers:
        result['initial_checkpoints'] = {}
        for n, receipts in prior['physical_receipts'].items():
            for receipt in receipts:
                path = data[int(n)]/'pg_parwal'/str(receipt[2])/'checkpoint'
                raw = path.read_bytes()
                assert len(raw) == struct.calcsize('@IIQQ'), path
                magic, relation, wal_lsn, part_lsn = struct.unpack('@IIQQ', raw)
                assert (magic, relation, wal_lsn, part_lsn) == (0x43484B50, receipt[3], 0, 0), path
                result['initial_checkpoints'][str(path)] = {
                    'relfilenumber': relation, 'pg_wal_lsn': wal_lsn, 'partition_lsn': part_lsn}
    if a.followers: assert result.get('followers_completed'), result.get('onboarding')
    result['passed'] = True
except BaseException:
    result['error'] = traceback.format_exc()
    result['diagnostics'] = {}
    for n in connections:
        try:
            result['diagnostics'][n] = {
                'recovery': query(n, 'SELECT partdist.node_recovery_ready(),partdist.demux_is_ready()'),
                'groups': query(n, 'SELECT * FROM partdist.pg_raft_group_status()')}
        except BaseException as error:
            result['diagnostics'][n] = {'error': str(error)}
    raise
finally:
    for n in sorted(started, reverse=True):
        if n in connections: connections.pop(n).close()
        if not (data[n]/'postmaster.pid').exists(): continue
        r = run([prefix/'bin/pg_ctl', '-D', data[n], '-w', '-t', '25', '-m', 'fast', 'stop'], f'stop-{n}', check=False)
        if r.returncode: run([prefix/'bin/pg_ctl', '-D', data[n], '-w', '-t', '15', '-m', 'immediate', 'stop'], f'stop-immediate-{n}')
    for _ in range(100):
        while True:
            try:
                pid, _ = os.waitpid(-1, os.WNOHANG)
                if not pid: break
            except ChildProcessError: break
        if not any(processes().values()): break
        time.sleep(.05)
    result['cleanup'] = processes(); save()
    assert not any(result['cleanup'].values()), result['cleanup']
print(json.dumps({'passed': result['passed'], 'queries': len(result['queries']), 'result': str(root/'result.json')}))
