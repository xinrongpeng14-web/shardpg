#!/usr/bin/env python3
"""Exercise the actual recovery reply collector with libpq transport doubles.
No real sockets, files or durability are tested here; live recovery is separate.
"""
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[1]/'src/wal/shard_fileset.c'

class RecoveryReplyTest(unittest.TestCase):
    def test_complete_reply_and_warning_classification(self):
        cc = shutil.which(os.environ.get('CC', 'cc'))
        if not cc:
            self.skipTest('C compiler unavailable')
        text = SOURCE.read_text()
        funcs = []
        for name, result in [('reprovision_query', 'PGresult \\*'),
                             ('reprovision_handover_warning', 'bool')]:
            m = re.search(r'static '+result+r'\s+'+name+r'\(.*?\n\}', text, re.S)
            self.assertIsNotNone(m, name)
            funcs.append(m.group())
        source = r'''
#include <assert.h>
#include <stdbool.h>
#include <stddef.h>
#include <string.h>
#include <setjmp.h>
typedef long TimestampTz;
enum { CONNECTION_OK, CONNECTION_BAD, PQTRANS_IDLE, PQTRANS_INTRANS,
       PGRES_TUPLES_OK, PGRES_FATAL_ERROR, PGRES_COPY_IN, PGRES_COMMAND_OK };
typedef struct { int status; bool cleared; } PGresult;
typedef struct {
    PGresult *results[4]; int pos, connection, xact, nonblocking, sent;
    int flush_fail, consume_fail, busy, writes, close_count;
} PGconn;
static long ticks;
static bool interrupted;
static jmp_buf jump;
#define PG_TRY() do { if (setjmp(jump)==0) {
#define PG_CATCH() } else {
#define PG_END_TRY() } } while (0)
#define PG_RE_THROW() return NULL
#define CHECK_FOR_INTERRUPTS() do { if (interrupted) longjmp(jump,1); } while (0)
#define WL_LATCH_SET 1
#define WL_SOCKET_READABLE 2
#define WL_SOCKET_WRITEABLE 4
#define WL_TIMEOUT 8
#define WL_EXIT_ON_PM_DEATH 16
#define PG_WAIT_EXTENSION 0
#define MyLatch 0
static TimestampTz GetCurrentTimestamp(void) { return ticks++; }
static bool TimestampDifferenceExceeds(long a,long b,int timeout) { return b-a>timeout; }
static int PQstatus(PGconn *c) { return c->connection; }
static int PQtransactionStatus(PGconn *c) { return c->xact; }
static int PQsetnonblocking(PGconn *c,int b) { (void)b; return c->nonblocking; }
static int PQsendQuery(PGconn *c,const char *q) { assert(!strcmp(q,"SELECT 1"));return c->sent; }
static int PQflush(PGconn *c) {
    if (c->flush_fail) return -1;
    if (c->writes) { c->writes--;return 1; } return 0;
}
static int PQconsumeInput(PGconn *c) { return !c->consume_fail; }
static int PQisBusy(PGconn *c) { return c->busy; }
static PGresult *PQgetResult(PGconn *c) { return c->results[c->pos++]; }
static int PQresultStatus(PGresult *r) { return r->status; }
static void PQclear(PGresult *r) { assert(r && !r->cleared);r->cleared=true; }
static int PQsocket(PGconn *c) { (void)c;return 1; }
static void PQfinish(PGconn *c) { c->close_count++; }
static void ResetLatch(int l) { (void)l; }
static int WaitLatchOrSocket(int l,int flags,int fd,long ms,int event) {
    (void)l;(void)flags;(void)fd;(void)ms;(void)event;return 0;
}
'''+'\n'.join(funcs)+r'''
static PGconn make(PGresult *a, PGresult *b) {
    PGconn c={.results={a,b,NULL,NULL},.connection=CONNECTION_OK,
              .xact=PQTRANS_IDLE,.sent=1};ticks=0;interrupted=false;return c;
}
int main(void) {
    PGresult a={PGRES_TUPLES_OK,false},b={PGRES_FATAL_ERROR,false};
    PGconn c=make(&a,NULL);
    assert(reprovision_query(&c,"SELECT 1",50)==&a && c.pos==2 && !a.cleared);
    PQclear(&a);c=make(&b,NULL);
    assert(reprovision_query(&c,"SELECT 1",50)==&b && c.pos==2);PQclear(&b);
    a.cleared=b.cleared=false;c=make(&a,&b);
    assert(!reprovision_query(&c,"SELECT 1",50) && a.cleared && b.cleared);
    a.cleared=false;c=make(&a,NULL);c.writes=4;
    assert(reprovision_query(&c,"SELECT 1",50)==&a && c.writes==0);PQclear(&a);
    a.cleared=false;c=make(&a,NULL);
    assert(!reprovision_query(&c,"SELECT 1",1) && a.cleared && c.pos==1);
    a.cleared=false;c=make(&a,NULL);c.busy=1;
    assert(!reprovision_query(&c,"SELECT 1",5) && !a.cleared && c.pos==0);
    c=make(&a,NULL);c.consume_fail=1;assert(!reprovision_query(&c,"SELECT 1",5));
    c=make(&a,NULL);c.flush_fail=1;assert(!reprovision_query(&c,"SELECT 1",5));
    c=make(&a,NULL);c.connection=CONNECTION_BAD;assert(!reprovision_query(&c,"SELECT 1",5));
    c=make(&a,NULL);c.xact=PQTRANS_INTRANS;assert(!reprovision_query(&c,"SELECT 1",5));
    c=make(&a,NULL);c.sent=0;assert(!reprovision_query(&c,"SELECT 1",5));
    c=make(&a,NULL);c.nonblocking=1;assert(!reprovision_query(&c,"SELECT 1",5));
    c=make(NULL,NULL);assert(!reprovision_query(&c,"SELECT 1",5));
    a.status=PGRES_COPY_IN;a.cleared=false;c=make(&a,NULL);
    assert(!reprovision_query(&c,"SELECT 1",50) && a.cleared);
    a.status=PGRES_COMMAND_OK;a.cleared=false;c=make(&a,NULL);
    assert(!reprovision_query(&c,"SELECT 1",50) && a.cleared);
    a.status=PGRES_TUPLES_OK;a.cleared=false;c=make(&a,NULL);interrupted=true;
    assert(!reprovision_query(&c,"SELECT 1",50) && c.close_count==1);
    assert(!reprovision_handover_warning(NULL));
    assert(!reprovision_handover_warning("other"));
    assert(!reprovision_handover_warning("2026-11-04|data corruption"));
    assert(reprovision_handover_warning("2026-11-04|复制挂钩失败：本事务已中止，但 leader 侧的物理截断不随回滚撤销，副本可能已分叉（§13 约束 13）"));
    assert(!reprovision_handover_warning("2026-11-04|复制挂钩失败：本事务已中止，但 leader 侧的物理截断不随回滚撤销，副本可能已分叉（§13 约束 13）suffix"));
    return 0;
}
'''
        with tempfile.TemporaryDirectory(prefix='reprovision-reply-') as td:
            p=Path(td)/'case.c';exe=Path(td)/'case';p.write_text(source)
            build=subprocess.run([cc,'-std=c11','-Wall','-Wextra','-Werror','-O0',str(p),'-o',str(exe)],capture_output=True,text=True,timeout=30)
            self.assertEqual(build.returncode,0,build.stdout+build.stderr)
            run=subprocess.run([str(exe)],capture_output=True,text=True,timeout=10)
            self.assertEqual(run.returncode,0,run.stdout+run.stderr)

if __name__=='__main__':
    unittest.main(verbosity=2)
