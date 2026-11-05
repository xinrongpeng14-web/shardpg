#!/usr/bin/env python3
"""Exercise the production native 2PC result collector with libpq doubles.

No cluster or real sockets are involved.  This verifies result ownership and
the fail-closed protocol boundary, not durable Raft acknowledgement or real prepared transaction recovery.
"""
from pathlib import Path
import os
import re
import shutil
import subprocess
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[1] / "src/raft_consensus.c"


class NativeResultBoundaryTest(unittest.TestCase):
    def test_complete_single_result_only(self):
        compiler = shutil.which(os.environ.get("CC", "cc"))
        if not compiler:
            self.skipTest("C compiler unavailable")
        match = re.search(
            r"static PGresult \*\s+dtx_native_result_bounded\(PGconn \*conn, TimestampTz start, int timeout_ms\)\s*\{.*?\n\}",
            SOURCE.read_text(), re.S)
        self.assertIsNotNone(match, "production collector missing")
        program = r"""
#include <assert.h>
#include <stdbool.h>
#include <stddef.h>
typedef long TimestampTz;
typedef enum { PGRES_COMMAND_OK, PGRES_FATAL_ERROR, PGRES_TUPLES_OK,
               PGRES_COPY_IN, PGRES_COPY_OUT, PGRES_COPY_BOTH,
               PGRES_PIPELINE_SYNC, PGRES_PIPELINE_ABORTED, PGRES_BAD_RESPONSE } ExecStatusType;
typedef enum { CONNECTION_OK, CONNECTION_BAD } ConnStatusType;
typedef enum { PQTRANS_IDLE, PQTRANS_INTRANS, PQTRANS_INERROR, PQTRANS_UNKNOWN } PGTransactionStatusType;
typedef struct { ExecStatusType status; bool cleared; } PGresult;
typedef struct {
    PGresult *results[4]; int pos;
    bool ready[4]; int waits;
    ConnStatusType conn_status; PGTransactionStatusType xact_status;
} PGconn;
static bool pq_wait_ready_bounded(PGconn *c, TimestampTz start, int ms) {
    (void) start; (void) ms; return c->ready[c->waits++];
}
static PGresult *PQgetResult(PGconn *c) { return c->results[c->pos++]; }
static ExecStatusType PQresultStatus(const PGresult *r) { return r->status; }
static void PQclear(PGresult *r) { assert(r && !r->cleared); r->cleared = true; }
static ConnStatusType PQstatus(const PGconn *c) { return c->conn_status; }
static PGTransactionStatusType PQtransactionStatus(const PGconn *c) { return c->xact_status; }
""" + match.group(0) + r"""
static PGconn make_conn(PGresult *a, PGresult *b) {
    PGconn c = { .results = {a,b,NULL,NULL}, .ready = {true,true,true,true},
                 .conn_status=CONNECTION_OK, .xact_status=PQTRANS_IDLE };
    return c;
}
int main(void) {
    PGresult a = { PGRES_COMMAND_OK, false }, b = { PGRES_FATAL_ERROR, false };
    PGconn c = make_conn(&a,NULL);
    assert(dtx_native_result_bounded(&c,0,50)==&a && !a.cleared && c.pos==2);
    PQclear(&a);
    b.cleared=false; c=make_conn(&b,NULL);
    assert(dtx_native_result_bounded(&c,0,50)==&b && !b.cleared); PQclear(&b);
    a.cleared=b.cleared=false; c=make_conn(&a,&b);
    assert(!dtx_native_result_bounded(&c,0,50) && a.cleared && b.cleared);
    a.cleared=b.cleared=false; b.status=PGRES_COMMAND_OK; c=make_conn(&a,&b);
    assert(!dtx_native_result_bounded(&c,0,50) && a.cleared && b.cleared);
    a.cleared=false; a.status=PGRES_COPY_IN; c=make_conn(&a,NULL);
    assert(!dtx_native_result_bounded(&c,0,50) && a.cleared && c.pos==1 && c.waits==1);
    a.cleared=false; a.status=PGRES_PIPELINE_SYNC; c=make_conn(&a,NULL);
    assert(!dtx_native_result_bounded(&c,0,50) && a.cleared && c.pos==1);
    a.cleared=false; a.status=PGRES_TUPLES_OK; c=make_conn(&a,NULL);
    assert(!dtx_native_result_bounded(&c,0,50) && a.cleared);
    a.cleared=false; a.status=PGRES_COMMAND_OK; c=make_conn(&a,NULL); c.ready[0]=false;
    assert(!dtx_native_result_bounded(&c,0,50) && !a.cleared && c.pos==0);
    a.cleared=false; c=make_conn(&a,NULL); c.ready[1]=false;
    assert(!dtx_native_result_bounded(&c,0,50) && a.cleared && c.pos==1);
    a.cleared=false; c=make_conn(&a,NULL); c.xact_status=PQTRANS_INTRANS;
    assert(!dtx_native_result_bounded(&c,0,50) && a.cleared);
    a.cleared=false; c=make_conn(&a,NULL); c.conn_status=CONNECTION_BAD;
    assert(!dtx_native_result_bounded(&c,0,50) && a.cleared);
    c=make_conn(NULL,NULL); assert(!dtx_native_result_bounded(&c,0,50));
    return 0;
}
"""
        with tempfile.TemporaryDirectory(prefix="raft-native-result-") as td:
            cfile = Path(td) / "case.c"
            binary = Path(td) / "case"
            cfile.write_text(program)
            build = subprocess.run([compiler, "-std=c11", "-Wall", "-Wextra", "-Werror",
                                    "-O0", str(cfile), "-o", str(binary)],
                                   text=True, capture_output=True, timeout=30)
            self.assertEqual(build.returncode, 0, build.stdout + build.stderr)
            run = subprocess.run([str(binary)], text=True, capture_output=True, timeout=10)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
