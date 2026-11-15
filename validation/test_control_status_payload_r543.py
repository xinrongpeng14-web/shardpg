"""Exercise the production status-payload validator in a private PostgreSQL.

This checks the actual SPI expression, not Raft ordering or an integrated node.
The only server is a newly created fixture instance with a private Unix socket.
"""
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import time
import traceback

import psycopg2

ROOT = Path('/work/scale-e2e-v8')
WORK = ROOT / 'control-status-payload-r543'
OUT = ROOT / 'evidence/control-status-payload-r543'
PG = Path('/work/pg-install-r506-legacy/bin')
SOURCE = Path('/source/pg-raft-src/src/raft_consensus.c')
INCLUDE = Path('/source/pg-raft-src/include')
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert ROOT.resolve() == ROOT and not WORK.exists() and not OUT.exists()
assert os.stat(ROOT).st_dev == os.stat('/work').st_dev == os.stat('/').st_dev
OUT.mkdir(exist_ok=False)
WORK.mkdir(exist_ok=False)
SOCKET_DIR = WORK / 'socket'
SOCKET_DIR.mkdir()
DATA = WORK / 'data'
result = {'scope': __doc__, 'started': time.time(), 'steps': [], 'checks': {},
          'server_started': False, 'server_stopped': False}

def save():
    tmp = OUT / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    os.replace(tmp, OUT / 'result.json')

def run(label, command, timeout=300):
    step = {'label': label, 'command': command, 'started': time.time()}
    result['steps'].append(step)
    save()
    proc = subprocess.run(command, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          timeout=timeout, check=False, env=dict(os.environ, LC_ALL='C'))
    (OUT / (label + '.log')).write_text(proc.stdout)
    step.update({'returncode': proc.returncode, 'finished': time.time()})
    save()
    if proc.returncode:
        raise RuntimeError(label + ' failed; inspect retained log')

def owned_postmaster():
    lines = (DATA / 'postmaster.pid').read_text().splitlines()
    assert len(lines) >= 4 and lines[1] == str(DATA) and lines[3] == '18943'
    pid = int(lines[0])
    assert pid > 1 and str(DATA).encode() in Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0')
    return pid

started = False
try:
    save()
    source = SOURCE.read_text()
    spi_start = source.index('static bool\nraft_persist_spi_begin(')
    spi_end = source.index('/* partdist.raft_log', spi_start)
    start = source.index('static bool\ncontrol_status_payload_node(')
    end = source.index('static bool\ncontrol_status_was_retired(', start)
    spi, validator = source[spi_start:spi_end], source[start:end]
    result['source_sha256'] = hashlib.sha256(source.encode()).hexdigest()
    result['validator_sha256'] = hashlib.sha256(validator.encode()).hexdigest()
    code = '''#include "pg_raft.h"
#include "access/xact.h"
#include "fmgr.h"
#include "utils/builtins.h"
#include "utils/snapmgr.h"
#include "catalog/pg_type.h"
PG_MODULE_MAGIC;
''' + spi + '\n' + validator + '''
PG_FUNCTION_INFO_V1(test_status_payload);
Datum test_status_payload(PG_FUNCTION_ARGS)
{
    char *payload = text_to_cstring(PG_GETARG_TEXT_PP(0));
    int node = -1;
    bool ok = control_status_payload_node(payload, &node);
    PG_RETURN_INT32(ok ? node : -1);
}
'''
    c_path, so_path = WORK / 'validator.c', WORK / 'validator.so'
    c_path.write_text(code)
    run('compile', ['gcc', '-shared', '-fPIC', '-O0', '-g0', '-I' + str(INCLUDE),
                    '-I/work/pg-install-r506-legacy/include',
                    '-I/work/pg-install-r506-legacy/include/postgresql/server',
                    '-I/work/pg-install-r506-legacy/include/postgresql/internal',
                    str(c_path), '-o', str(so_path)])
    run('initdb', [str(PG / 'initdb'), '-D', str(DATA), '--auth-local=trust',
                   '--auth-host=reject', '--no-locale', '--encoding=UTF8'])
    assert DATA.is_dir() and not DATA.is_symlink() and DATA.resolve().is_relative_to(WORK)
    run('start', [str(PG / 'pg_ctl'), '-D', str(DATA), '-l', str(OUT / 'postgres.log'),
                  '-o', f"-c listen_addresses='' -c unix_socket_directories={SOCKET_DIR} -c port=18943",
                  '-w', 'start'], timeout=120)
    started = True
    result['server_started'] = True
    result['postmaster_pid'] = owned_postmaster()
    save()
    db = psycopg2.connect(host=str(SOCKET_DIR), port=18943, user='postgres', dbname='postgres', connect_timeout=10)
    db.autocommit = True
    try:
        with db.cursor() as q:
            q.execute('CREATE FUNCTION public.test_status_payload(text) RETURNS integer AS %s, %s LANGUAGE C',
                      (str(so_path), 'test_status_payload'))
            cases = [
                ({'node_id': 51, 'status': 'active'}, 51),
                ({'node_id': 51, 'status': 'down'}, 51),
                ({'node_id': 65534, 'status': 'syncing', 'hostname': 'edge.example',
                  'port': 2345, 'display_name': 'edge65'}, 65534),
                ({'node_id': 51, 'status': 'active', 'port': None, 'display_name': None}, 51),
                ({'node_id': 0, 'status': 'active'}, -1),
                ({'node_id': 65535, 'status': 'active'}, -1),
                ({'node_id': 51}, -1),
                ({'node_id': 51, 'status': 'invalid'}, -1),
                ({'node_id': 51, 'status': 'down', 'port': 0}, -1),
                ({'node_id': 51, 'status': 'down', 'display_name': 'not valid'}, -1),
                ([], -1),
                ({'node_id': None, 'status': 'active'}, -1),
            ]
            for payload, expected in cases:
                q.execute('SELECT public.test_status_payload(%s)', (json.dumps(payload),))
                assert q.fetchone() == (expected,), (payload, expected)
            for payload in ('not json', '{"node_id":"not-int","status":"active"}',
                            '{"node_id":51,"status":"active","port":"bad"}'):
                try:
                    q.execute('SELECT public.test_status_payload(%s)', (payload,))
                    raise AssertionError('malformed payload unexpectedly accepted')
                except psycopg2.Error as exc:
                    assert exc.pgcode == '22P02', (payload, exc.pgcode)
            result['checks'] = {'valid_and_invalid_cases': len(cases),
                                'malformed_casts_rejected': 3}
            result['passed'] = True
    finally:
        db.close()
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    if started:
        try:
            result['postmaster_pid_before_stop'] = owned_postmaster()
            run('stop', [str(PG / 'pg_ctl'), '-D', str(DATA), '-m', 'fast', '-w', 'stop'], timeout=120)
            result['server_stopped'] = True
        except BaseException as exc:
            result['stop_error'] = repr(exc)
            result['passed'] = False
    result['finished'] = time.time()
    save()

print(json.dumps({'passed': result.get('passed', False), 'evidence': str(OUT)}))
