#!/usr/bin/env python3
"""Isolated PG lock primitive test; it does not test real file writers."""
from pathlib import Path
import json
import os
import re
import shutil
import subprocess
import time
import psycopg2

run_id = os.environ.get('SHARDPG_LOCK_TEST_ID', 'r584')
if not re.fullmatch(r'r[0-9]+', run_id):
    raise ValueError('invalid isolated test id')
base = Path('/work/scale-e2e-v8/shard-storage-lock-' + run_id)
source = Path('/work/scale-e2e-v8/partwal-capture-r580/pg-partdist-src')
runtime = Path('/work/scale-e2e-v8/worker-scope-r583/runtime')
base.mkdir(exist_ok=False)
tested = base / 'tested'
(tested / 'include').mkdir(parents=True)
(tested / 'src').mkdir()
shutil.copy2(source / 'include/shard_storage_guard.h', tested / 'include')
shutil.copy2(source / 'src/shard_storage_guard.c', tested / 'src')
data, sock, pg = base / 'data', base / 'socket', runtime / 'bin'
sock.mkdir()
log = base / 'commands.log'

def run(*args):
    p = subprocess.run(args, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    with log.open('a') as f:
        f.write(repr(args) + '\n' + p.stdout + '\nrc=' + str(p.returncode) + '\n')
    if p.returncode:
        raise RuntimeError('command failed: ' + repr(args))

wrapper = base / 'probe.c'
wrapper.write_text('''#include "postgres.h"\n#include "fmgr.h"\n#include "shard_storage_guard.h"\nPG_MODULE_MAGIC;\nvoid _PG_init(void) { ShardStorageGuardInit(); }\nPG_FUNCTION_INFO_V1(test_create);\nDatum test_create(PG_FUNCTION_ARGS) { PG_RETURN_BOOL(ShardStorageTryCreateLock(PG_GETARG_OID(0))); }\nPG_FUNCTION_INFO_V1(test_write);\nDatum test_write(PG_FUNCTION_ARGS) { PG_RETURN_BOOL(ShardStorageTryWriteLock(PG_GETARG_OID(0))); }\nPG_FUNCTION_INFO_V1(test_txwrite);\nDatum test_txwrite(PG_FUNCTION_ARGS) { PG_RETURN_BOOL(ShardStorageTryTransactionWriteLock(PG_GETARG_OID(0))); }\nPG_FUNCTION_INFO_V1(test_held);\nDatum test_held(PG_FUNCTION_ARGS) { PG_RETURN_BOOL(ShardStorageTransactionWriteHeld(PG_GETARG_OID(0))); }\nPG_FUNCTION_INFO_V1(test_release);\nDatum test_release(PG_FUNCTION_ARGS) { PG_RETURN_BOOL(ShardStorageReleaseWriteLock(PG_GETARG_OID(0))); }\n''')
inc = Path('/work/pg-install-r506-legacy/include')
run('gcc', '-D_GNU_SOURCE', '-std=gnu99', '-fPIC', '-shared', '-O0',
    '-I' + str(tested / 'include'), '-I' + str(inc / 'postgresql/server'),
    '-I' + str(inc / 'postgresql/internal'), '-I' + str(inc),
    str(tested / 'src/shard_storage_guard.c'), str(wrapper), '-o', str(base / 'probe.so'))
run(str(pg / 'initdb'), '-D', str(data), '-A', 'trust', '--no-locale')
with (data / 'postgresql.conf').open('a') as f:
    f.write("\nlisten_addresses=''\nport=19107\nunix_socket_directories='" + str(sock) + "'\n")
try:
    run(str(pg / 'pg_ctl'), '-D', str(data), '-l', str(base / 'server.log'), '-w', 'start')
    a = psycopg2.connect(host=str(sock), port=19107, user='postgres', dbname='postgres')
    b = psycopg2.connect(host=str(sock), port=19107, user='postgres', dbname='postgres')
    a.autocommit = b.autocommit = True
    x, y = a.cursor(), b.cursor()
    for name, symbol in [('test_create', 'test_create'), ('test_write', 'test_write'),
                         ('test_txwrite', 'test_txwrite'), ('test_held', 'test_held'),
                         ('test_release', 'test_release')]:
        x.execute("CREATE FUNCTION public." + name + "(oid) RETURNS boolean AS '" +
                  str(base / 'probe') + "','" + symbol + "' LANGUAGE C STRICT")
    def scalar(c, sql):
        c.execute(sql)
        return c.fetchone()[0]
    x.execute('BEGIN')
    assert scalar(x, 'SELECT test_create(10001)') is True
    assert scalar(x, 'SELECT test_held(10001)') is False
    assert scalar(y, 'SELECT test_write(10001)') is False
    assert scalar(y, 'SELECT test_write(10002)') is True
    assert scalar(y, 'SELECT test_release(10002)') is True
    assert scalar(x, 'SELECT test_write(10001)') is True
    assert scalar(x, 'SELECT test_release(10001)') is True
    x.execute('ROLLBACK')
    assert scalar(y, 'SELECT test_write(10001)') is True
    x.execute('BEGIN')
    assert scalar(x, 'SELECT test_create(10001)') is False
    assert scalar(y, 'SELECT test_release(10001)') is True
    assert scalar(x, 'SELECT test_create(10001)') is True
    pid = scalar(x, 'SELECT pg_backend_pid()')
    assert scalar(y, 'SELECT pg_terminate_backend(%d)' % pid) is True
    acquired = False
    for _ in range(100):
        if scalar(y, 'SELECT test_write(10001)'):
            acquired = True
            break
        time.sleep(0.1)
    assert acquired
    assert scalar(y, 'SELECT test_release(10001)') is True
    a.close()
    a = psycopg2.connect(host=str(sock), port=19107, user='postgres', dbname='postgres')
    a.autocommit = True
    x = a.cursor()
    y.execute('BEGIN')
    y.execute('SAVEPOINT s')
    assert scalar(y, 'SELECT test_txwrite(10002)') is True
    assert scalar(y, 'SELECT test_held(10002)') is True
    x.execute('BEGIN')
    assert scalar(x, 'SELECT test_create(10002)') is False
    y.execute('ROLLBACK TO SAVEPOINT s')
    assert scalar(y, 'SELECT test_held(10002)') is False
    assert scalar(x, 'SELECT test_create(10002)') is True
    x.execute('ROLLBACK')
    y.execute('COMMIT')
    y.execute('BEGIN')
    assert scalar(y, 'SELECT test_txwrite(10003)') is True
    y.execute('SAVEPOINT nested')
    assert scalar(y, 'SELECT test_txwrite(10003)') is True
    y.execute('ROLLBACK TO SAVEPOINT nested')
    assert scalar(y, 'SELECT test_held(10003)') is True
    x.execute('BEGIN')
    assert scalar(x, 'SELECT test_create(10003)') is False
    y.execute('COMMIT')
    assert scalar(y, 'SELECT test_held(10003)') is False
    assert scalar(x, 'SELECT test_create(10003)') is True
    x.execute('ROLLBACK')
    y.execute('BEGIN')
    y.execute('SAVEPOINT nested')
    assert scalar(y, 'SELECT test_txwrite(10004)') is True
    y.execute('RELEASE SAVEPOINT nested')
    assert scalar(y, 'SELECT test_held(10004)') is True
    x.execute('BEGIN')
    assert scalar(x, 'SELECT test_create(10004)') is False
    y.execute('COMMIT')
    assert scalar(y, 'SELECT test_held(10004)') is False
    assert scalar(x, 'SELECT test_create(10004)') is True
    x.execute('ROLLBACK')
    (base / 'result.json').write_text(json.dumps({'different_shards': 'passed',
        'exclusive_vs_shared': 'passed', 'same_backend_nested': 'passed',
        'rollback_release': 'passed', 'terminated_backend_release': 'passed',
        'subtransaction_lock_release': 'passed',
        'parent_fence_survives_subabort': 'passed',
        'subcommit_reparent': 'passed'}, indent=2))
    a.close()
    b.close()
finally:
    if (data / 'postmaster.pid').exists():
        run(str(pg / 'pg_ctl'), '-D', str(data), '-m', 'fast', '-w', 'stop')
