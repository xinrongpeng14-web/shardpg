#!/usr/bin/env python3
"""Private PostgreSQL test of real fsync setting changes and OS fd errors."""
from pathlib import Path
import json
import os
import re
import shutil
import subprocess
import time
import psycopg2

run_id = os.environ.get('SHARDPG_DURABLE_TEST_ID', 'r588')
if not re.fullmatch(r'r[0-9]+', run_id):
    raise ValueError('invalid isolated test id')
base = Path('/work/scale-e2e-v8/durable-io-' + run_id)
source = Path('/work/scale-e2e-v8/partwal-capture-r580/pg-partdist-src')
runtime = Path('/work/scale-e2e-v8/worker-scope-r583/runtime')
base.mkdir(exist_ok=False)
tested = base / 'tested'
(tested / 'include').mkdir(parents=True)
(tested / 'src').mkdir()
shutil.copy2(source / 'include/shard_durable_io.h', tested / 'include')
shutil.copy2(source / 'src/shard_durable_io.c', tested / 'src')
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
wrapper.write_text('''#include "postgres.h"\n#include "fmgr.h"\n#include "utils/builtins.h"\n#include <errno.h>\n#include <fcntl.h>\n#include <unistd.h>\n#include "shard_durable_io.h"\nPG_MODULE_MAGIC;\nvoid _PG_init(void) { ShardDurableIoInit(); }\nPG_FUNCTION_INFO_V1(test_fsync);\nDatum test_fsync(PG_FUNCTION_ARGS) { char *p=text_to_cstring(PG_GETARG_TEXT_PP(0)); bool bad=PG_GETARG_BOOL(1); int fd=open(p,O_WRONLY|O_CREAT|O_TRUNC,0600),r,e; if(fd<0) PG_RETURN_INT32(-errno); if(write(fd,"test",4)!=4) { e=errno;close(fd);PG_RETURN_INT32(-e); } if(bad) close(fd); r=ShardDurableSyncFd(fd);e=errno;if(!bad) close(fd);PG_RETURN_INT32(r==0?0:-e); }\nPG_FUNCTION_INFO_V1(test_dirsync);\nDatum test_dirsync(PG_FUNCTION_ARGS) { char *p=text_to_cstring(PG_GETARG_TEXT_PP(0));int r=ShardDurableSyncDirectory(p);PG_RETURN_INT32(r==0?0:-errno); }\n''')
inc = Path('/work/pg-install-r506-legacy/include')
run('gcc', '-D_GNU_SOURCE', '-std=gnu99', '-fPIC', '-shared', '-O0',
    '-I' + str(tested / 'include'), '-I' + str(inc / 'postgresql/server'),
    '-I' + str(inc / 'postgresql/internal'), '-I' + str(inc),
    str(tested / 'src/shard_durable_io.c'), str(wrapper), '-o', str(base / 'probe.so'))
run(str(pg / 'initdb'), '-D', str(data), '-A', 'trust', '--no-locale')
with (data / 'postgresql.conf').open('a') as f:
    f.write("\nlisten_addresses=''\nport=19107\nunix_socket_directories='" + str(sock) + "'\n")
try:
    run(str(pg / 'pg_ctl'), '-D', str(data), '-l', str(base / 'server.log'), '-w', 'start')
    db = psycopg2.connect(host=str(sock), port=19107, user='postgres', dbname='postgres')
    db.autocommit = True
    c = db.cursor()
    c.execute("CREATE FUNCTION test_fsync(text,boolean) RETURNS integer AS %s,'test_fsync' LANGUAGE C STRICT", (str(base / 'probe'),))
    c.execute("CREATE FUNCTION test_dirsync(text) RETURNS integer AS %s,'test_dirsync' LANGUAGE C STRICT", (str(base / 'probe'),))
    file = str(base / 'durable-data')
    def scalar(sql, params=None):
        c.execute(sql, params)
        return c.fetchone()[0]
    def set_fsync(value):
        c.execute('ALTER SYSTEM SET fsync = ' + ("'on'" if value else "'off'"))
        assert scalar('SELECT pg_reload_conf()') is True
        expected = 'on' if value else 'off'
        for _ in range(150):
            if scalar('SHOW fsync') == expected:
                return
            time.sleep(0.1)
        raise AssertionError('fsync reload timed out')
    assert scalar('SHOW fsync') == 'on'
    assert scalar('SELECT test_fsync(%s,false)', (file,)) == 0
    assert scalar('SELECT test_dirsync(%s)', (str(base),)) == 0
    assert scalar('SELECT test_fsync(%s,true)', (file,)) == -9  # EBADF
    set_fsync(False)
    for sql, params in [('SELECT test_fsync(%s,false)', (file,)),
                        ('SELECT test_dirsync(%s)', (str(base),))]:
        try:
            c.execute(sql, params)
            raise AssertionError('fsync=off unexpectedly committed')
        except psycopg2.Error as e:
            assert e.pgcode == '55000' and 'disabled fsync' in str(e)
    set_fsync(True)
    assert scalar('SELECT test_fsync(%s,false)', (file,)) == 0
    assert scalar('SELECT test_dirsync(%s)', (str(base),)) == 0
    admin = psycopg2.connect(host=str(sock), port=19107, user='postgres', dbname='postgres')
    admin.autocommit = True
    ac = admin.cursor()
    c.execute('BEGIN')
    assert scalar('SELECT test_fsync(%s,false)', (file,)) == 0
    before = scalar('SELECT pg_conf_load_time()')
    ac.execute("ALTER SYSTEM SET fsync = 'on'")
    ac.execute('SELECT pg_reload_conf()')
    assert ac.fetchone()[0] is True
    for _ in range(150):
        if scalar('SELECT pg_conf_load_time()') != before:
            break
        time.sleep(0.1)
    else:
        raise AssertionError('transaction reload epoch did not advance')
    assert scalar('SELECT test_fsync(%s,false)', (file,)) == -11  # EAGAIN
    try:
        c.execute('COMMIT')
        raise AssertionError('reload-crossing transaction unexpectedly committed')
    except psycopg2.Error as e:
        assert e.pgcode == '55000' and 'configuration reload' in str(e)
    assert scalar('SELECT test_fsync(%s,false)', (file,)) == 0
    admin.close()
    (base / 'result.json').write_text(json.dumps({'real_reload_off_refused': True,
        'real_reload_on_succeeds': True, 'invalid_fd_error_propagated': True,
        'transaction_reload_rejected_and_retry_succeeds': True,
        'scope': 'standalone sync helper, not disk power loss or full ParWAL'}, indent=2))
    db.close()
finally:
    if (data / 'postmaster.pid').exists():
        run(str(pg / 'pg_ctl'), '-D', str(data), '-m', 'fast', '-w', 'stop')
