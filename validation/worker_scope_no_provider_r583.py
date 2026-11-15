#!/usr/bin/env python3
"""Private PG component check: missing precreate hook/provider fails closed.

This does not simulate consensus and does not validate worker admission.
Run only as postgres inside the disposable validation container.
"""
from pathlib import Path
import json
import hashlib
import shutil
import subprocess

import psycopg2

base = Path('/work/scale-e2e-v8/worker-scope-r583')
source = Path('/work/scale-e2e-v8/partwal-capture-r580/pg-partdist-src')
runtime_source = Path('/work/scale-e2e-v8/onboarding-r573/runtime')
base.mkdir(exist_ok=False)
runtime = base / 'runtime'
shutil.copytree(runtime_source, runtime, symlinks=True)
for rel in ('src/shard_worker_create.c', 'include/shard_worker_create.h',
            'include/partwal_sync.h'):
    dest = base / 'tested' / rel
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source / rel, dest)
for p in runtime.rglob('*'):
    if p.is_symlink() and not p.resolve(strict=False).is_relative_to(runtime):
        raise RuntimeError('external runtime symlink: ' + str(p))
data = base / 'data'
sock = base / 'socket'
sock.mkdir()
pg = runtime / 'bin'
log = base / 'commands.log'

def run(*args):
    p = subprocess.run(args, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    with log.open('a') as f:
        f.write(repr(args) + '\n' + p.stdout + '\nrc=' + str(p.returncode) + '\n')
    if p.returncode:
        raise RuntimeError('command failed: ' + repr(args))

wrapper = base / 'module.c'
wrapper.write_text('''#include "postgres.h"\n#include "fmgr.h"\n#include "shard_worker_create.h"\nPG_MODULE_MAGIC;\nvoid _PG_init(void) { ShardWorkerCreateInit(); }\nbool PartWALSyncReserveFresh(Oid s,const RelFileLocator *l,const ShardWorkerCreateOwner *o) { return false; }\nvoid PartWALSyncFinishFresh(Oid s,const ShardWorkerCreateOwner *o,bool c) {}\nbool ShardStorageTryCreateLock(Oid s) { return false; }\n''')
inc = Path('/work/pg-install-r506-legacy/include')
run('gcc', '-D_GNU_SOURCE', '-std=gnu99', '-fPIC', '-shared', '-O0',
    '-I' + str(base / 'tested/include'), '-I' + str(source / 'include'),
    '-I' + str(inc / 'postgresql/server'),
    '-I' + str(inc / 'postgresql/internal'), '-I' + str(inc),
    str(base / 'tested/src/shard_worker_create.c'), str(wrapper), '-o', str(base / 'probe.so'))
(base / 'source-sha256.json').write_text(json.dumps({rel: hashlib.sha256(
    (base / 'tested' / rel).read_bytes()).hexdigest() for rel in
    ('src/shard_worker_create.c', 'include/shard_worker_create.h', 'include/partwal_sync.h')}, indent=2))
run(str(pg / 'initdb'), '-D', str(data), '-A', 'trust', '--no-locale')
with (data / 'postgresql.conf').open('a') as f:
    f.write("\nlisten_addresses=''\nport=19107\nunix_socket_directories='" + str(sock) + "'\n")
try:
    run(str(pg / 'pg_ctl'), '-D', str(data), '-l', str(base / 'server.log'), '-w', 'start')
    db = psycopg2.connect(host=str(sock), port=19107, user='postgres', dbname='postgres')
    db.autocommit = True
    c = db.cursor()
    for name, result, symbol, signature in [
        ('worker_begin', 'void', 'partdist_worker_create_begin', 'uuid'),
        ('worker_finish', 'void', 'partdist_worker_create_finish', 'uuid'),
        ('worker_capabilities', 'jsonb', 'partdist_worker_create_capabilities', '')]:
        c.execute("CREATE FUNCTION public." + name + "(" + signature + ") RETURNS " + result +
                  " AS '" + str(base / 'probe') + "','" + symbol + "' LANGUAGE C")
    c.execute('SELECT public.worker_capabilities()')
    caps = c.fetchone()[0]
    assert not caps['pg_bound'] and not caps['provider_callbacks_complete']
    assert not caps['citus_consumer_installed'] and not caps['current_authorization_proven']
    c.execute('BEGIN')
    c.execute('SAVEPOINT s')
    try:
        c.execute("SELECT public.worker_begin('11111111-1111-1111-1111-111111111111')")
        raise AssertionError('missing hook unexpectedly accepted')
    except psycopg2.Error as e:
        assert e.pgcode == '55000' and 'precreation hook is unavailable' in str(e)
        failure = str(e)
    c.execute('ROLLBACK TO SAVEPOINT s')
    c.execute('SELECT 1')
    assert c.fetchone() == (1,)
    c.execute('COMMIT')
    try:
        c.execute("SELECT public.worker_finish('11111111-1111-1111-1111-111111111111')")
        raise AssertionError('finish unexpectedly accepted')
    except psycopg2.Error as e:
        assert 'scope is incomplete' in str(e)
    (base / 'result.json').write_text(json.dumps({'capabilities': caps, 'failure': failure,
        'savepoint_rollback_and_commit': 'passed', 'finish_without_begin': 'rejected'}, indent=2))
    db.close()
finally:
    if (data / 'postmaster.pid').exists():
        run(str(pg / 'pg_ctl'), '-D', str(data), '-m', 'fast', '-w', 'stop')
