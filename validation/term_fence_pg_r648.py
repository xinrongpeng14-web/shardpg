"""Real PG backend concurrency for extracted term-fence helpers, not Raft E2E."""
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import threading
import time
import traceback
import psycopg2

root = Path('/work/scale-e2e-v8')
run_name = os.environ.get('SHARDPG_TERM_FENCE_RUN', 'term-fence-pg-r648')
assert run_name.startswith('term-fence-pg-r') and '/' not in run_name
out = root / run_name
runtime = root / 'runtime-fgi-private-r601'
source = Path('/source/pg-raft-src/src/raft_consensus.c')
port = int(os.environ.get('SHARDPG_TERM_FENCE_PORT', '19148'))
assert os.geteuid() != 0 and Path('/.dockerenv').exists()
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert not out.exists()
with socket.socket() as s:
    s.bind(('127.0.0.1', port))
out.mkdir()
data = out / 'data'
result = {'scope': __doc__, 'passed': False, 'started': time.time(), 'steps': []}
started = False

def save():
    (out / 'result.json').write_text(json.dumps(result, indent=2))

def run(label, args, timeout=600):
    p = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                         text=True, start_new_session=True)
    try:
        output, _ = p.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(p.pid, signal.SIGKILL)
        output, _ = p.communicate()
        (out / (label + '.log')).write_text(output)
        result['steps'].append({'name': label, 'timeout': timeout})
        save()
        raise
    (out / (label + '.log')).write_text(output)
    result['steps'].append({'name': label, 'code': p.returncode})
    save()
    if p.returncode:
        raise RuntimeError(label + ' failed')

try:
    src = source.read_text()
    result['source_sha256'] = hashlib.sha256(src.encode()).hexdigest()
    begin = src.index('typedef struct DataTermFence\n')
    end = src.index('\nstatic bool\ndata_follower_conflict_blocked', begin)
    helper = src[begin:end]
    module = r'''
#include "postgres.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "utils/builtins.h"
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
PG_MODULE_MAGIC;
#define RAFT_CONTROL_GROUP 0
#define RAFT_FOLLOWER 0
#define RAFT_LEADER 1
typedef struct { slock_t mutex; int state; int64 current_term; int leader_id; } C;
typedef struct { slock_t mutex; } L;
typedef struct {
 C cons; L log; uint64 slot_generation, ingress_inventory_lease;
 int ingress_inventory_pid; bool ingress_pending, ingress_inventory_recovery_required;
 int64 observed_higher_term, service_ready_term;
} G;
typedef struct { int64 group_id; G *g; C *cons; L *log; } RaftGroupCtx;
static G *g; static shmem_request_hook_type old_req; static shmem_startup_hook_type old_start;
static void req(void) { if(old_req) old_req(); RequestNamedLWLockTranche("fixture_term",1); RequestAddinShmemSpace(MAXALIGN(sizeof(G))); }
static void start(void) { bool found; if(old_start) old_start(); LWLockAcquire(AddinShmemInitLock,LW_EXCLUSIVE);
 g=ShmemInitStruct("fixture_term_state",sizeof(G),&found); if(!found){memset(g,0,sizeof(*g));SpinLockInit(&g->cons.mutex);SpinLockInit(&g->log.mutex);g->slot_generation=1;g->cons.state=RAFT_LEADER;g->cons.current_term=1;g->ingress_inventory_recovery_required=true;} LWLockRelease(AddinShmemInitLock); }
void _PG_init(void){old_req=shmem_request_hook;shmem_request_hook=req;old_start=shmem_startup_hook;shmem_startup_hook=start;}
static LWLock *raft_journal_lock(RaftGroupCtx *ctx){(void)ctx;return &GetNamedLWLockTranche("fixture_term")[0].lock;}
static RaftGroupCtx context(void){RaftGroupCtx c={1,g,&g->cons,&g->log};return c;}
''' + helper + r'''
static void mark(text *arg){char *p=text_to_cstring(arg);int fd=open(p,O_CREAT|O_EXCL|O_WRONLY,0600);if(fd<0)elog(ERROR,"marker: %m");close(fd);}
PG_FUNCTION_INFO_V1(fixture_capture);
Datum fixture_capture(PG_FUNCTION_ARGS){RaftGroupCtx c=context();LWLock *l=raft_journal_lock(&c);bool eligible;
 LWLockAcquire(l,LW_EXCLUSIVE);SpinLockAcquire(&g->log.mutex);eligible=!g->ingress_inventory_pid&&!g->ingress_inventory_recovery_required;SpinLockRelease(&g->log.mutex);
 SpinLockAcquire(&g->cons.mutex);eligible=eligible&&g->cons.state==RAFT_LEADER;SpinLockRelease(&g->cons.mutex);
 mark(PG_GETARG_TEXT_PP(0));pg_usleep(1500000L);
 if(eligible){SpinLockAcquire(&g->log.mutex);g->ingress_pending=true;SpinLockRelease(&g->log.mutex);}LWLockRelease(l);PG_RETURN_BOOL(eligible);}
PG_FUNCTION_INFO_V1(fixture_term);
Datum fixture_term(PG_FUNCTION_ARGS){RaftGroupCtx c=context();volatile DataTermFence f={0};bool ok=data_term_fence_enter(&c,&f);
 if(!ok)data_term_fence_observe_busy(&c,PG_GETARG_INT64(0));else {SpinLockAcquire(&g->cons.mutex);g->cons.current_term=PG_GETARG_INT64(0);SpinLockRelease(&g->cons.mutex);data_term_fence_exit(&c,&f,true);}PG_RETURN_BOOL(ok);}
PG_FUNCTION_INFO_V1(fixture_recover);
Datum fixture_recover(PG_FUNCTION_ARGS){SpinLockAcquire(&g->cons.mutex);if(g->cons.state==RAFT_LEADER)g->service_ready_term=g->cons.current_term;SpinLockRelease(&g->cons.mutex);SpinLockAcquire(&g->log.mutex);g->ingress_pending=false;g->ingress_inventory_recovery_required=false;SpinLockRelease(&g->log.mutex);PG_RETURN_VOID();}
PG_FUNCTION_INFO_V1(fixture_owner);
Datum fixture_owner(PG_FUNCTION_ARGS){RaftGroupCtx c=context();volatile DataTermFence f={0};
 if(!data_term_fence_enter(&c,&f))elog(ERROR,"fixture owner unavailable");mark(PG_GETARG_TEXT_PP(0));pg_usleep(30000000L);data_term_fence_exit(&c,&f,true);PG_RETURN_VOID();}
PG_FUNCTION_INFO_V1(fixture_state);
Datum fixture_state(PG_FUNCTION_ARGS){char b[256];SpinLockAcquire(&g->cons.mutex);SpinLockAcquire(&g->log.mutex);
 snprintf(b,sizeof b,"%d,%lld,%lld,%lld,%d,%d",g->cons.state,(long long)g->cons.current_term,(long long)g->observed_higher_term,(long long)g->service_ready_term,g->ingress_pending,g->ingress_inventory_recovery_required);
 SpinLockRelease(&g->log.mutex);SpinLockRelease(&g->cons.mutex);PG_RETURN_TEXT_P(cstring_to_text(b));}
'''
    (out / 'fixture.c').write_text(module)
    run('compile', ['gcc', '-D_GNU_SOURCE', '-shared', '-fPIC', '-O2', '-Werror=implicit-function-declaration',
                    '-I'+str(runtime/'include/postgresql/server'), '-I'+str(runtime/'include/postgresql/internal'),
                    str(out/'fixture.c'), '-o', str(out/'fixture.so')])
    run('initdb', [str(runtime/'bin/initdb'), '-D', str(data), '--auth=trust', '--no-locale', '--encoding=UTF8'])
    with (data/'postgresql.conf').open('a') as f:
        f.write("\nlisten_addresses='127.0.0.1'\nport=%d\nunix_socket_directories='%s'\nshared_preload_libraries='%s'\n" % (port, out, out/'fixture'))
    run('start', [str(runtime/'bin/pg_ctl'), '-D', str(data), '-l', str(out/'server.log'), '-w', '-t', '120', 'start'])
    started = True
    def connect():
        c=psycopg2.connect(host='127.0.0.1',port=port,dbname='postgres',user='postgres');c.autocommit=True;return c
    with connect() as c:
        with c.cursor() as cur:
            for name,args,ret in [('capture','text','boolean'),('term','bigint','boolean'),('recover','','void'),('state','','text'),('owner','text','void')]:
                cur.execute('CREATE FUNCTION fixture_'+name+'('+args+') RETURNS '+ret+' AS %s,%s LANGUAGE C', (str(out/'fixture'),'fixture_'+name))
            cur.execute('SELECT fixture_recover()')
    answers={}
    def capture():
        try:
            with connect() as c:
                with c.cursor() as cur:
                    cur.execute('SELECT fixture_capture(%s)',(str(out/'holding'),));answers['capture']=cur.fetchone()[0]
        except BaseException as e: answers['capture']=repr(e)
    thread=threading.Thread(target=capture,daemon=True);thread.start()
    deadline=time.monotonic()+30
    while not (out/'holding').exists() and time.monotonic()<deadline:time.sleep(.02)
    assert (out/'holding').exists()
    with connect() as c:
        with c.cursor() as cur:
            cur.execute('SELECT fixture_term(2)');answers['busy']=cur.fetchone()[0]
            cur.execute('SELECT fixture_state()');answers['during']=cur.fetchone()[0]
    thread.join(15)
    assert not thread.is_alive()
    with connect() as c:
        with c.cursor() as cur:
            cur.execute('SELECT fixture_state()');answers['after']=cur.fetchone()[0]
            cur.execute('SELECT fixture_recover()')
            cur.execute('SELECT fixture_term(2)');answers['retry']=cur.fetchone()[0]
            cur.execute('SELECT fixture_state()');answers['final']=cur.fetchone()[0]
    result['answers']=answers
    assert answers == {'busy':False,'during':'0,1,2,0,0,1','capture':True,
                       'after':'0,1,2,0,1,1','retry':True,'final':'0,2,2,0,0,0'}
    owner={}
    def hold_owner():
        try:
            with connect() as c:
                with c.cursor() as cur:
                    cur.execute('SELECT pg_backend_pid()');owner['pid']=cur.fetchone()[0]
                    cur.execute('SELECT fixture_owner(%s)',(str(out/'owner-held'),))
        except BaseException as e:owner['exit']=repr(e)
    worker=threading.Thread(target=hold_owner,daemon=True);worker.start()
    deadline=time.monotonic()+30
    while not (out/'owner-held').exists() and time.monotonic()<deadline:time.sleep(.02)
    assert (out/'owner-held').exists() and owner.get('pid',0)>0
    os.kill(owner['pid'],signal.SIGKILL)
    worker.join(30)
    assert not worker.is_alive()
    deadline=time.monotonic()+120
    while True:
        try:
            with connect() as c:
                with c.cursor() as cur:
                    cur.execute('SELECT fixture_state()');owner['after_restart']=cur.fetchone()[0]
                    cur.execute('SELECT fixture_term(3)');owner['blocked_before_recovery']=cur.fetchone()[0]
                    cur.execute('SELECT fixture_recover()')
                    cur.execute('SELECT fixture_term(3)');owner['retry']=cur.fetchone()[0]
            break
        except psycopg2.OperationalError:
            if time.monotonic()>deadline:raise
            time.sleep(.2)
    result['owner_kill']=owner
    assert owner['after_restart']=='1,1,0,0,0,1' and owner['blocked_before_recovery'] is False and owner['retry'] is True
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
            pid=int(lines[0]); assert str(data).encode() in Path('/proc/%d/cmdline'%pid).read_bytes().split(b'\0')
            run('stop',[str(runtime/'bin/pg_ctl'),'-D',str(data),'-m','immediate','-w','-t','60','stop'],timeout=90)
        except BaseException:result['stop_error']=traceback.format_exc()
    result['finished']=time.time();save()
