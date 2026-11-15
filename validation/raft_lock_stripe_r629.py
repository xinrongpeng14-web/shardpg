"""Exercise the production conditional journal acquisition in real PG backends.

One disposable container, one new PGDATA; no existing cluster is touched.
The fixture extracts the real lock-acquisition helper but does not execute
Raft bootstrap, recovery, filesystem writes or any business transaction.
"""
import hashlib
import json
import os
import signal
from pathlib import Path
import socket
import subprocess
import threading
import time
import traceback
import psycopg2

root = Path('/work/scale-e2e-v8')
run_name = os.environ.get('SHARDPG_STRIPE_RUN', 'raft-lock-stripe-r629')
assert run_name.startswith('raft-lock-stripe-r') and '/' not in run_name
out = root / run_name
runtime = root / 'runtime-fgi-private-r601'
source = Path('/source/pg-raft-src/src/raft_consensus.c')
port = int(os.environ.get('SHARDPG_STRIPE_PORT', '19141'))
assert os.geteuid() != 0 and Path('/.dockerenv').exists()
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert not out.exists()
with socket.socket() as s:
    s.bind(('127.0.0.1', port))
out.mkdir()
data = out / 'data'
ready_a, ready_b = out / 'journal-held', out / 'hardstate-held'
result = {'passed': False, 'started': time.time(), 'steps': [], 'scope': __doc__}
started = False

def save():
    (out / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2))

def run(label, args, timeout=600):
    p = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                         text=True, start_new_session=True)
    try:
        output, _ = p.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(p.pid, signal.SIGKILL)
        output, _ = p.communicate()
        (out / (label + '.log')).write_text(output)
        result['steps'].append({'name': label, 'command': args, 'timeout': timeout})
        save()
        raise
    (out / (label + '.log')).write_text(output)
    result['steps'].append({'name': label, 'command': args, 'exit': p.returncode})
    save()
    if p.returncode:
        raise RuntimeError(label + ' failed')

try:
    src = source.read_text()
    result['consensus_sha256'] = hashlib.sha256(src.encode()).hexdigest()
    begin = src.index('static bool\nraft_any_hardstate_lock_held(')
    end = src.index('\n/* A private session advisory lock', begin)
    helper = src[begin:end]
    module = r'''
#include "postgres.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/builtins.h"
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
PG_MODULE_MAGIC;
#define PG_RAFT_HARDSTATE_LOCK_PARTITIONS 64
static shmem_request_hook_type previous;
static void request_locks(void) {
 if(previous) previous();
 RequestNamedLWLockTranche("pg_raft_hardstate",64);
 RequestNamedLWLockTranche("fixture_journal",128);
}
void _PG_init(void) {previous=shmem_request_hook;shmem_request_hook=request_locks;}
''' + helper + r'''
static void marker(text *arg) {
 char *name=text_to_cstring(arg);int fd=open(name,O_WRONLY|O_CREAT|O_EXCL,0600);
 if(fd<0) elog(ERROR,"cannot create fixture signal: %m");
 if(close(fd)) elog(ERROR,"cannot close fixture signal: %m");
}
static bool exists(text *arg) {char *name=text_to_cstring(arg);return access(name,F_OK)==0;}
PG_FUNCTION_INFO_V1(fixture_journal_first);
Datum fixture_journal_first(PG_FUNCTION_ARGS) {
 LWLock *j=&GetNamedLWLockTranche("fixture_journal")[1].lock;
 LWLock *h=&GetNamedLWLockTranche("pg_raft_hardstate")[1].lock;
 int i;LWLockAcquire(j,LW_EXCLUSIVE);marker(PG_GETARG_TEXT_PP(0));
 for(i=0;i<2000 && !exists(PG_GETARG_TEXT_PP(1));i++)pg_usleep(10000L);
 if(i==2000) elog(ERROR,"fixture hardstate holder did not start");
 LWLockAcquire(h,LW_EXCLUSIVE);LWLockRelease(h);LWLockRelease(j);PG_RETURN_BOOL(true);
}
PG_FUNCTION_INFO_V1(fixture_hard_first);
Datum fixture_hard_first(PG_FUNCTION_ARGS) {
 LWLock *j=&GetNamedLWLockTranche("fixture_journal")[1].lock;
 LWLock *h=&GetNamedLWLockTranche("pg_raft_hardstate")[1].lock;
 bool got;int saved;LWLockAcquire(h,LW_EXCLUSIVE);marker(PG_GETARG_TEXT_PP(0));pg_usleep(1000000L);
 errno=0;got=raft_journal_acquire(j);saved=errno;
 if(got)LWLockRelease(j);LWLockRelease(h);
 if(got || saved!=EAGAIN) elog(ERROR,"expected retryable journal contention");
 PG_RETURN_BOOL(true);
}
'''
    (out / 'fixture.c').write_text(module)
    run('compile', ['gcc', '-D_GNU_SOURCE', '-shared', '-fPIC', '-O2', '-Werror=implicit-function-declaration',
                    '-I'+str(runtime/'include/postgresql/server'), '-I'+str(runtime/'include/postgresql/internal'),
                    str(out/'fixture.c'), '-o', str(out/'fixture.so')])
    run('initdb', [str(runtime/'bin/initdb'), '-D', str(data), '--auth=trust', '--no-locale', '--encoding=UTF8'])
    with (data/'postgresql.conf').open('a') as f:
        f.write("\nlisten_addresses='127.0.0.1'\nport=%d\nunix_socket_directories='%s'\nshared_preload_libraries='%s'\n" %
                (port, out, out/'fixture'))
    run('start', [str(runtime/'bin/pg_ctl'), '-D', str(data), '-l', str(out/'server.log'), '-w', '-t', '120', 'start'])
    started = True
    with psycopg2.connect(host='127.0.0.1', port=port, dbname='postgres', user='postgres') as setup:
        setup.autocommit = True
        with setup.cursor() as cur:
            cur.execute("CREATE FUNCTION fixture_a(text,text) RETURNS boolean AS %s,'fixture_journal_first' LANGUAGE C STRICT", (str(out/'fixture'),))
            cur.execute("CREATE FUNCTION fixture_b(text) RETURNS boolean AS %s,'fixture_hard_first' LANGUAGE C STRICT", (str(out/'fixture'),))
    answers = {}
    def call(name, sql, args):
        try:
            with psycopg2.connect(host='127.0.0.1',port=port,dbname='postgres',user='postgres') as c:
                with c.cursor() as cur:
                    cur.execute("SET statement_timeout='20s'")
                    cur.execute(sql,args)
                    answers[name]=cur.fetchone()[0]
        except BaseException as exc:
            answers[name]=repr(exc)
    a=threading.Thread(target=call,args=('journal_first','SELECT fixture_a(%s,%s)',(str(ready_a),str(ready_b))),daemon=True)
    a.start()
    deadline=time.monotonic()+20
    while not ready_a.exists() and time.monotonic()<deadline: time.sleep(.02)
    assert ready_a.exists(), 'first PG backend did not hold journal stripe'
    b=threading.Thread(target=call,args=('hardstate_first','SELECT fixture_b(%s)',(str(ready_b),)),daemon=True)
    b.start();a.join(30);b.join(30)
    result['answers']=answers
    assert not a.is_alive() and not b.is_alive() and answers=={'journal_first':True,'hardstate_first':True}
    result['passed']=True
except BaseException:
    result['error']=traceback.format_exc()
    raise
finally:
    pidfile=data/'postmaster.pid'
    if started or pidfile.exists():
        try:
            lines=pidfile.read_text().splitlines()
            assert len(lines)>=4 and lines[1]==str(data) and int(lines[3])==port
            pid=int(lines[0])
            assert str(data).encode() in Path('/proc/%d/cmdline'%pid).read_bytes().split(b'\0')
            run('stop',[str(runtime/'bin/pg_ctl'),'-D',str(data),'-m','immediate','-w','-t','60','stop'],timeout=90)
        except BaseException: result['stop_error']=traceback.format_exc()
    result['finished']=time.time();save()
