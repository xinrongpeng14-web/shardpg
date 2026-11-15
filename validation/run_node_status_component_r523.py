#!/usr/bin/env python3
"""Build and test OP_NODE_STATUS SQL in a dedicated standalone PGDATA.

Never uses the running multi-node PGDATA or shared installation; creates one
private PostgreSQL instance listening only on a private Unix socket. The
fixture and logs are retained. It is a SQL component/build check, not a Raft
replay, retirement, restart, concurrency-protocol or product acceptance test.
"""
import hashlib
import json
import os
import pathlib
import shutil
import socket
import subprocess
import time
import traceback

root = pathlib.Path('/work/scale-e2e-v8')
assert os.geteuid() != 0 and socket.gethostname() == '118ac2a4668c'
assert pathlib.Path('/.dockerenv').exists()
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and os.stat('/work').st_dev == os.stat('/').st_dev
install = pathlib.Path('/work/pg-install-r506-legacy')
assert install.resolve() == install
work = root / 'node-status-test-r523'
out = root / 'evidence/node-status-component-r523'
assert not work.exists() and not out.exists()
assert os.statvfs(root).f_bavail * os.statvfs(root).f_frsize > 1024 * 1024 * 1024
work.mkdir()
out.mkdir()
(work / 'TEST_ONLY').write_text('node status component fixture r523\n')
result = {'scope': __doc__, 'started': time.time(), 'steps': [], 'server_started': False,
          'server_stopped': False}


def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    tmp.replace(out / 'result.json')


def run(label, command, timeout, env=None):
    item = {'label': label, 'command': command, 'started': time.time()}
    result['steps'].append(item)
    save()
    with (out / (label + '.log')).open('x') as log:
        proc = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT,
                              timeout=timeout, env=env, check=False)
    item.update({'returned': time.time(), 'returncode': proc.returncode})
    save()
    assert proc.returncode == 0, f'{label} failed, inspect its retained log'


try:
    save()
    source = pathlib.Path('/source/pg-raft-src')
    build = work / 'build'
    shutil.copytree(source, build, ignore=shutil.ignore_patterns('.git', '__pycache__', '*.o', '*.so', '*.bc', '*.pyc'))
    source_file = source / 'src/raft_apply.c'
    test_file = source / 'test/test_node_status_apply_integration.py'
    result['source_sha256'] = hashlib.sha256(source_file.read_bytes()).hexdigest()
    result['test_sha256'] = hashlib.sha256(test_file.read_bytes()).hexdigest()
    assert hashlib.sha256((build / 'src/raft_apply.c').read_bytes()).hexdigest() == result['source_sha256']
    save()
    run('build', ['make', '-C', str(build), '-j1', 'PG_CONFIG=' + str(install / 'bin/pg_config'),
                  'SHARDPG_FAULT_TESTING=1'], 1200)
    data = work / 'pgdata'
    sock = work / 'socket'
    sock.mkdir()
    run('initdb', [str(install / 'bin/initdb'), '-D', str(data), '-A', 'trust', '--no-locale',
                   '--encoding=UTF8'], 300)
    options = f"-c listen_addresses='' -c unix_socket_directories={sock} -c port=18778"
    result['start_attempted'] = True
    save()
    run('start', [str(install / 'bin/pg_ctl'), '-D', str(data), '-l', str(work / 'server.log'),
                  '-o', options, '-w', '-t', '60', 'start'], 90)
    result['server_started'] = True
    result['postmaster_pid'] = (data / 'postmaster.pid').read_text().splitlines()[0]
    save()
    run('createdb', [str(install / 'bin/createdb'), '-h', str(sock), '-p', '18778', '-U', 'postgres',
                     'node_status_component'], 60)
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1', TMPDIR=str(work),
        SHARDPG_NODE_STATUS_TEST_DSN=f'host={sock} port=18778 user=postgres dbname=node_status_component connect_timeout=5')
    run('component', ['python3', str(test_file)], 120, env)
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    if result.get('server_started'):
        # Only stop the postmaster in the directory this script just created.
        assert (work / 'TEST_ONLY').read_text() == 'node status component fixture r523\n'
        assert data.parent == work and data.resolve() == data
        try:
            run('stop', [str(install / 'bin/pg_ctl'), '-D', str(data), '-m', 'fast', '-w',
                         '-t', '60', 'stop'], 90)
            result['server_stopped'] = True
        except Exception as exc:
            result['stop_error'] = repr(exc)
            result['passed'] = False
    result['finished'] = time.time()
    save()

print(json.dumps({'passed': result.get('passed', False), 'evidence': str(out)}))
