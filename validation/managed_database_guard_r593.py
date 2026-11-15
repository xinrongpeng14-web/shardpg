#!/usr/bin/env python3
"""Isolated SQL installation and missing DB_BIND provider rejection test."""
from pathlib import Path
import json
import shutil
import subprocess
import psycopg2

base = Path('/work/scale-e2e-v8/managed-db-guard-r593')
source = Path('/work/scale-e2e-v8/partwal-capture-r580/pg-partdist-src')
runtime = Path('/work/scale-e2e-v8/worker-scope-r583/runtime')
base.mkdir(exist_ok=False)
tested = base / 'tested'
(tested / 'include').mkdir(parents=True)
(tested / 'src').mkdir()
for rel in ('include/shard_managed_database.h', 'include/shard_durable_io.h',
            'src/shard_managed_database.c', 'src/shard_durable_io.c'):
    shutil.copy2(source / rel, tested / rel)
sql = (source / 'sql/onboarding_prepare.sql').read_text()
sql = sql[sql.index('-- PG-transactional half of an authenticated, committed DB_BIND.'):]
sql = sql.replace('$libdir/pg_partdist', str(base / 'probe'))
(base / 'tested-binding.sql').write_text(sql)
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
wrapper.write_text('#include "postgres.h"\n#include "fmgr.h"\n#include "shard_durable_io.h"\nPG_MODULE_MAGIC;\nvoid _PG_init(void) { ShardDurableIoInit(); }\n')
inc = Path('/work/pg-install-r506-legacy/include')
run('gcc', '-D_GNU_SOURCE', '-std=gnu99', '-fPIC', '-shared', '-O0',
    '-I' + str(tested / 'include'), '-I' + str(inc / 'postgresql/server'),
    '-I' + str(inc / 'postgresql/internal'), '-I' + str(inc),
    str(tested / 'src/shard_managed_database.c'), str(tested / 'src/shard_durable_io.c'),
    str(wrapper), '-o', str(base / 'probe.so'))
run(str(pg / 'initdb'), '-D', str(data), '-A', 'trust', '--no-locale')
with (data / 'postgresql.conf').open('a') as f:
    f.write("\nlisten_addresses=''\nport=19107\nunix_socket_directories='" + str(sock) + "'\n")
try:
    run(str(pg / 'pg_ctl'), '-D', str(data), '-l', str(base / 'server.log'), '-w', 'start')
    db = psycopg2.connect(host=str(sock), port=19107, user='postgres', dbname='postgres')
    db.autocommit = True
    c = db.cursor()
    c.execute('CREATE SCHEMA partdist')
    c.execute(sql)
    try:
        c.execute("SELECT partdist.install_managed_database_binding('11111111-1111-1111-1111-111111111111')")
        raise AssertionError('missing binding provider unexpectedly accepted')
    except psycopg2.Error as e:
        assert e.pgcode == '55000' and 'binding is unavailable' in str(e)
        failure = str(e)
    c.execute('SELECT count(*) FROM partdist.managed_database_identity')
    assert c.fetchone() == (0,)
    (base / 'result.json').write_text(json.dumps({'sql_install': 'passed',
        'missing_provider': 'rejected', 'no_marker_synthesized': True, 'error': failure,
        'scope': 'standalone DB binding component; no control authority, real DB_BIND or demux'}, indent=2))
    db.close()
finally:
    if (data / 'postmaster.pid').exists():
        run(str(pg / 'pg_ctl'), '-D', str(data), '-m', 'fast', '-w', 'stop')
