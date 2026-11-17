"""Actual CLI preparation/admission followed by DB_BIND without a restart.

Only exclusive offline copies of the owned five-node control fixture and one
new node83 run. Original directories/runtime remain stopped and SHA-matched.
This tests empty-node recovery, not data admission or business migration.
"""
import argparse
import ctypes
import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import shutil
import socket
import subprocess
import threading
import time
import traceback
import uuid

import psycopg2

parser = argparse.ArgumentParser()
parser.add_argument('--run', required=True)
parser.add_argument('--build', required=True)
parser.add_argument('--resume', help='Retain an earlier owned fixture and its original node/request')
parser.add_argument('--crash-trace', type=Path, help='Owned diagnostic-only signal trace library')
parser.add_argument('--probe-library', type=Path, help='Run actual pre-connect native workers during admission')
parser.add_argument('--allocator-perturb', type=int, default=0, help='Diagnostic glibc allocation fill byte')
args = parser.parse_args()
assert re.fullmatch(r'new-node-recovery-r[0-9]+', args.run)
assert re.fullmatch(r'driver-replay-r[0-9]+', args.build)
assert args.resume is None or re.fullmatch(r'new-node-recovery-r[0-9]+', args.resume)
assert 0 <= args.allocator_perturb <= 255
assert not args.allocator_perturb or (args.crash_trace and not args.resume)
assert socket.gethostname() == '118ac2a4668c'
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0
base = Path('/work/scale-e2e-v8/normal-current-afa936b')
if args.crash_trace:
    assert args.crash_trace.is_relative_to(base) and args.crash_trace.is_file()
if args.probe_library:
    assert not args.resume and args.crash_trace
    assert args.probe_library.is_relative_to(base) and args.probe_library.is_file()
prefix = base/'driver-kernel-r5/install'
accepted = json.loads((base/args.build/'result.json').read_text())
assert accepted['passed']
for path, digest in accepted['artifacts'].items():
    assert hashlib.sha256(Path(path).read_bytes()).hexdigest() == digest, path
source = {n: (base/f'cluster/control-bootstrap-r2/node{n}' if n < 4 else base/f'admission/node{n}')
          for n in [1, 2, 3, 79, 80]}
ports = {1: 19371, 2: 19372, 3: 19373, 79: 19379, 80: 19380, 83: 19383}
passfile = base/'admission/pgpass'
assert passfile.is_file()
root = base/args.run
assert not root.exists()


def processes():
    found = {'postgres': [], 'zombies': []}
    for p in Path('/proc').glob('[0-9]*/status'):
        try:
            status = p.read_text(); name = (p.parent/'comm').read_text().strip()
        except FileNotFoundError:
            continue
        if name == 'postgres': found['postgres'].append(int(p.parent.name))
        if 'State:\tZ' in status: found['zombies'].append(int(p.parent.name))
    return found


def demux_processes(postmaster):
    found = []
    for p in Path('/proc').glob('[0-9]*/status'):
        try:
            status = p.read_text()
            commandline = (p.parent/'cmdline').read_bytes()
        except FileNotFoundError:
            continue
        parent = re.search(r'^PPid:\s*(\d+)', status, re.MULTILINE)
        if parent and parent[1] == postmaster and b'pg_partdist demux' in commandline:
            found.append(int(p.parent.name))
    return found


assert not any(processes().values()), processes()
for p in source.values():
    assert p.is_dir() and not (p/'postmaster.pid').exists(), p
    assert not any(x.is_symlink() for x in p.rglob('*')), p
root.mkdir()
account = pwd.getpwnam('postgres')
os.chown(root, account.pw_uid, account.pw_gid)
(root/'socket').mkdir(); os.chown(root/'socket', account.pw_uid, account.pw_gid)
data = {n: root/f'node{n}' for n in ports}
if args.resume:
    previous = base/args.resume
    prior = json.loads((previous/'result.json').read_text())
    assert prior['source_unchanged'] and not any(prior['cleanup'].values())
    data = {n: previous/f'node{n}' for n in ports}
    for p in data.values():
        assert p.is_dir() and not (p/'postmaster.pid').exists()
        assert not any(x.is_symlink() for x in p.rglob('*'))
started = set()
connections = {}
result = {'passed': False, 'scope': __doc__, 'commands': [], 'queries': [], 'checks': {}}
result['tested_build'] = {'run': args.build, 'artifacts': accepted['artifacts']}
if args.resume: result['resumed_from'] = args.resume
if args.crash_trace:
    result['diagnostic_trace_library'] = {'path': str(args.crash_trace),
        'sha256': hashlib.sha256(args.crash_trace.read_bytes()).hexdigest()}
if args.probe_library:
    result['native_probe_library'] = {'path': str(args.probe_library),
        'sha256': hashlib.sha256(args.probe_library.read_bytes()).hexdigest()}
result['allocator_perturb'] = args.allocator_perturb
(root/'test-script.py').write_bytes(Path(__file__).read_bytes())


def save():
    (root/'result.json').write_text(json.dumps(result, indent=2, default=str))


def source_hashes():
    return {str(p): hashlib.sha256(p.read_bytes()).hexdigest()
            for directory in source.values() for p in directory.rglob('*') if p.is_file()}


original_hashes = source_hashes()
result['source_files_sha256'] = original_hashes
save()


def command(argv, label, check=True, timeout=45):
    argv = list(map(str, argv))
    environment = dict(os.environ, PGPASSFILE=str(passfile))
    if args.crash_trace and label == 'prepare-node83':
        environment['LD_PRELOAD'] = str(args.crash_trace)
    if args.allocator_perturb and label == 'prepare-node83':
        environment['MALLOC_PERTURB_'] = str(args.allocator_perturb)
    r = subprocess.run(['runuser', '-u', 'postgres', '--']+argv, capture_output=True,
                       text=True, timeout=timeout, env=environment)
    (root/(label+'.stdout')).write_text(r.stdout)
    (root/(label+'.stderr')).write_text(r.stderr)
    result['commands'].append({'label': label, 'argv': argv, 'returncode': r.returncode})
    save()
    if check: assert r.returncode == 0, (label, r.stdout[-2500:], r.stderr[-2500:])
    return r


def connect(node):
    c = psycopg2.connect(host='127.0.0.1', port=ports[node], user='postgres', dbname='postgres',
        passfile=str(passfile), connect_timeout=5, options='-c statement_timeout=30000',
        application_name='new-node-native-recovery')
    c.autocommit = True
    connections[node] = c
    assert query(node, 'SHOW data_directory') == [(str(data[node]),)]
    assert query(node, 'SHOW shardpg.first_shard_coordinator') == [('on',)]
    query(node, 'SET citus.override_table_visibility=off')


def start(node):
    log = root/f'node{node}.log'; log.touch(); os.chown(log, account.pw_uid, account.pw_gid)
    options = ' '.join(['-c data_directory='+str(data[node]), '-c port='+str(ports[node]),
        '-c listen_addresses=127.0.0.1', '-c shared_preload_libraries=citus,pg_partdist,pg_raft',
        '-c dynamic_library_path='+str(prefix/'lib/postgresql'),
        '-c unix_socket_directories='+str(root/'socket'),
        '-c external_pid_file='+str(root/f'node{node}.pid'), '-c logging_collector=off'])
    started.add(node)
    command([prefix/'bin/pg_ctl', '-D', data[node], '-l', log, '-o', options,
             '-w', '-t', '30', 'start'], f'start-{node}')
    connect(node)


def query(node, sql, parameters=None):
    item = {'node': node, 'sql': sql, 'parameters': parameters}
    result['queries'].append(item)
    try:
        with connections[node].cursor() as cur:
            cur.execute(sql, parameters)
            item['rows'] = cur.fetchall() if cur.description else None
            return item['rows']
    except psycopg2.Error as error:
        item['error'] = {'sqlstate': error.pgcode, 'message': error.diag.message_primary,
                         'detail': error.diag.message_detail, 'hint': error.diag.message_hint}
        raise
    finally:
        save()


def elected(expected, label):
    deadline = time.monotonic()+75
    while True:
        states = {n: query(n, 'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in started}
        leaders = [n for n, s in states.items() if s and s['role'] == 'leader']
        if len(leaders) == 1 and all(s and s['phase'] == 'stable' and s['committed_voters'] == expected
                                     for s in states.values()):
            leader = leaders[0]
            if query(leader, 'SELECT partdist.pg_raft_group_read_barrier(0,%s)',
                     (states[leader]['current_term'],))[0][0] > 0:
                result['checks'][label] = states; save(); return leader
        assert time.monotonic() < deadline, states
        time.sleep(.3)


def probe_native_workers(done, observations):
    connection = None
    try:
        connection = psycopg2.connect(host='127.0.0.1', port=19383, user='postgres', dbname='postgres',
            passfile=str(passfile), connect_timeout=5, options='-c statement_timeout=5000',
            application_name='native-preconnect-recovery-probes')
        connection.autocommit = True
        while not done.is_set():
            with connection.cursor() as cursor:
                cursor.execute('SELECT public.shardpg_test_demux_probe()')
                observations.append({'time': time.time(), 'registered': cursor.fetchone()[0]})
            done.wait(.5)
    except BaseException:
        observations.append({'error': traceback.format_exc()})
    finally:
        if connection is not None: connection.close()


try:
    if not args.resume:
        for n, original in source.items():
            shutil.copytree(original, data[n])
            for p in [data[n], *data[n].rglob('*')]: os.chown(p, account.pw_uid, account.pw_gid)
    for n in source:
        start(n)
        query(n, 'BEGIN'); query(n, 'SET LOCAL citus.enable_ddl_propagation=off')
        query(n, Path('/source/pg-partdist-src/sql/node_recovery.sql').read_text())
        query(n, 'COMMIT')
    if args.resume: start(83)
    elected(list(source)+([83] if args.resume else []), 'initial-native-voter-barrier')
    cli = ['python3', '/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py',
           '--coordinator-host', '127.0.0.1', '--coordinator-port', '19371', '--user', 'postgres',
           '--psql', str(prefix/'bin/psql'), '--timeout', '180', '--connect-timeout', '10']
    if not args.resume:
        started.add(83)  # cleanup also covers a partial prepare-node result
        command(cli+['prepare-node', '--host', '127.0.0.1', '--port', '19383', '--node-id', '83',
            '--node-name', 'edge83-native-recovery', '--data-dir', data[83], '--pg-bin', prefix/'bin',
            '--password-file', base/'admission/password', '--allow-cidr', '127.0.0.1/32',
            '--listen-address', '127.0.0.1', '--tso-host', '127.0.0.1', '--tso-port', '19371',
            '--max-prepared-transactions', '100', '--max-worker-processes', '32', '--max-groups', '32'],
            'prepare-node83', timeout=240)
        connect(83)
    original_pid = (data[83]/'postmaster.pid').read_text().splitlines()[0]
    add = ['add-node', '--host', '127.0.0.1', '--port', '19383', '--node-name', 'edge83-native-recovery']
    command(cli+add+['--check'], 'add-node83-check', timeout=240)
    if args.probe_library:
        query(83, 'BEGIN'); query(83, 'SET LOCAL citus.enable_ddl_propagation=off')
        query(83, "CREATE FUNCTION public.shardpg_test_demux_probe() RETURNS boolean AS %s,"
                  "'shardpg_test_demux_probe' LANGUAGE C VOLATILE", (str(args.probe_library),))
        query(83, "CREATE FUNCTION public.shardpg_test_preconnect_contention(text) RETURNS boolean AS %s,"
                  "'shardpg_test_preconnect_contention' LANGUAGE C VOLATILE STRICT",
                  (str(args.probe_library),))
        query(83, 'COMMIT')
        backend_pid = query(83, 'SELECT pg_backend_pid()')[0][0]
        contention_log = data[83]/'shardpgctl.log'
        contention_offset = contention_log.stat().st_size
        assert query(83, 'SELECT public.shardpg_test_preconnect_contention(%s)',
                     (str(args.probe_library),)) == [(True,)]
        assert query(83, 'SELECT pg_backend_pid()') == [(backend_pid,)]
        assert (data[83]/'postmaster.pid').read_text().splitlines()[0] == original_pid
        contention_marker = ('SHARDPG_TEST_PRECONNECT_CONTENTION passed: '
                             'unknown proof, no database connection')
        deadline = time.monotonic()+5
        while contention_marker not in contention_log.read_text()[contention_offset:]:
            assert time.monotonic() < deadline, contention_log.read_text()[-4000:]
            time.sleep(.05)
        assert 'terminated by signal' not in contention_log.read_text()[contention_offset:]
        result['checks']['preconnect-transition-contention'] = {
            'actual_native_provider': True, 'database_connected': False,
            'unknown_while_lock_held': True, 'postmaster_pid': original_pid,
            'backend_pid': backend_pid}
        save()
        done = threading.Event(); observations = []
        probes = threading.Thread(target=probe_native_workers, args=(done, observations))
        probes.start()
        try:
            command(cli+add, 'add-node83', timeout=240)
        finally:
            done.set(); probes.join(timeout=10)
            result['native_preconnect_probes'] = observations; save()
            assert not probes.is_alive(), 'native probe connection did not finish'
        assert not any('error' in item for item in observations), observations[-1:]
        deadline = time.monotonic()+15
        while demux_processes(original_pid):
            assert time.monotonic() < deadline, demux_processes(original_pid)
            time.sleep(.2)
    else:
        command(cli+add, 'add-node83', timeout=240)
    leader = elected(list(source)+[83], 'six-voter-final-configuration')
    # Address/membership admission does not fabricate a disabled genesis.
    # Until native enrollment creates it, missing DB history stays unknown.
    ready = query(83, 'SELECT partdist.node_recovery_ready(),partdist.demux_is_ready()')[0]
    if not args.resume: assert ready == (False, False), ready
    result['checks']['pre-bind-observation'] = {'node_ready': ready[0], 'demux_ready': ready[1]}
    binding = query(leader, 'SELECT partdist.pg_raft_recovery_database_binding()')[0][0]
    intent = (base/args.resume if args.resume else root)/'node83-db-bind-request.json'
    if not intent.exists():
        with intent.open('x') as file:
            json.dump({'request': str(uuid.uuid4()), 'database': binding['database']}, file)
            file.flush(); os.fsync(file.fileno())
        fd = os.open(intent.parent, os.O_RDONLY|os.O_DIRECTORY)
        try: os.fsync(fd)
        finally: os.close(fd)
    original = json.loads(intent.read_text())
    assert original['database'] == binding['database']
    request = original['request']
    result['checks']['original-bind-request'] = {'request': request, 'database': binding['database']}; save()
    bind = query(leader, 'SELECT partdist.pg_raft_control_bind_database(%s,%s::uuid,%s::uuid)',
                 (83, binding['database'], request))[0][0]
    assert bind['state'] == 'control_committed', bind
    deadline = time.monotonic()+60
    while True:
        try:
            proof = query(83, 'SELECT partdist.install_managed_database_binding(%s::uuid)', (request,))[0][0]
            break
        except psycopg2.Error as error:
            assert error.pgcode == '55000' and time.monotonic() < deadline, error
            time.sleep(.3)
    while True:
        ready = query(83, 'SELECT partdist.node_recovery_ready(),partdist.demux_is_ready()')[0]
        if ready == (True, True): break
        assert time.monotonic() < deadline, ready
        time.sleep(.2)
    assert (data[83]/'postmaster.pid').read_text().splitlines()[0] == original_pid
    exited = time.monotonic()+5
    while demux_processes(original_pid):
        assert time.monotonic() < exited, demux_processes(original_pid)
        time.sleep(.05)
    assert (data[83]/'pg_parwal/.demux_progress').stat().st_size == 16
    assert query(83, 'SELECT count(*) FROM pg_prepared_xacts') == [(0,)]
    assert query(83, 'SELECT partdist.dtx_pending_count()') == [(0,)]
    assert all(row[0] == 0 for row in query(83, 'SELECT group_id FROM partdist.pg_raft_group_status()'))
    result['checks']['bound-ready-without-restart'] = {'binding': proof, 'postmaster_pid': original_pid,
                                                       'node_ready': True, 'demux_ready': True}
    command(cli+add, 'add-node83-completed-retry', timeout=240)
    for p in root.glob('node*.log'):
        assert 'terminated by signal' not in p.read_text(), p
    result['passed'] = True
except BaseException:
    result['error'] = traceback.format_exc()
    raise
finally:
    for n in sorted(started, reverse=True):
        if n in connections: connections.pop(n).close()
        if not (data[n]/'postmaster.pid').exists(): continue
        try:
            stopped = command([prefix/'bin/pg_ctl', '-D', data[n], '-w', '-t', '25', '-m', 'fast', 'stop'],
                              f'cleanup-{n}', check=False)
            if stopped.returncode:
                command([prefix/'bin/pg_ctl', '-D', data[n], '-w', '-t', '15', '-m', 'immediate', 'stop'],
                        f'cleanup-immediate-{n}')
        except BaseException as error:
            result.setdefault('cleanup_errors', []).append(repr(error))
    for _ in range(100):
        while True:
            try:
                pid, _ = os.waitpid(-1, os.WNOHANG)
                if not pid: break
            except ChildProcessError: break
        if not any(processes().values()): break
        time.sleep(.05)
    result['cleanup'] = processes()
    result['source_unchanged'] = source_hashes() == original_hashes
    result['source_sha256'] = {name: hashlib.sha256(Path('/source', name).read_bytes()).hexdigest()
                              for name in ['pg-partdist-src/src/worker/demux_worker.c',
                                           'pg-raft-src/src/raft_consensus.c',
                                           'validation/test_new_node_recovery.py']}
    save()
    assert result['source_unchanged']
    assert not any(result['cleanup'].values()), result['cleanup']
print(json.dumps({'passed': result['passed'], 'queries': len(result['queries']), 'result': str(root/'result.json')}))
