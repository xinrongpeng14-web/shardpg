#!/usr/bin/env python3
"""Verify the production RPC collector against a disposable PostgreSQL.

Starts one Unix-socket-only instance under a fresh temporary directory.  This
is a libpq/result-ordering test, not a Raft durability or reconfiguration test.
Run as an unprivileged user with PG_CONFIG pointing at the test installation.
"""
from pathlib import Path
import os
import re
import shutil
import subprocess
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[1] / "src/raft_consensus.c"


def run(argv, **kwargs):
    return subprocess.run(argv, text=True, capture_output=True, timeout=60, **kwargs)


class RpcResultIntegrationTest(unittest.TestCase):
    def test_real_server_commit_error_and_result_boundary(self):
        if os.geteuid() == 0:
            self.skipTest("initdb must run as a non-root user")
        compiler = shutil.which(os.environ.get("CC", "cc"))
        pg_config = os.environ.get("PG_CONFIG", "pg_config")
        if not compiler or not shutil.which(pg_config):
            self.skipTest("C compiler and pg_config required")
        def config(opt):
            result = run([pg_config, opt])
            self.assertEqual(result.returncode, 0, result.stderr)
            return result.stdout.strip()
        bindir, includedir, libdir = config("--bindir"), config("--includedir"), config("--libdir")
        match = re.search(
            r"static PGresult \*\s+pq_result_bounded\(PGconn \*conn, TimestampTz start, int timeout_ms\)\s*\{.*?\n\}",
            SOURCE.read_text(), re.S)
        self.assertIsNotNone(match, "production collector missing")
        program = r"""
#include <libpq-fe.h>
#include <assert.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>
typedef long long TimestampTz;
static bool pq_wait_ready_bounded(PGconn *c, TimestampTz start, int ms) {
    (void) start;
    struct timespec delay={0,1000000};
    for (int i=0; i<ms; i++) {
        if (!PQconsumeInput(c)) return false;
        if (!PQisBusy(c)) return true;
        nanosleep(&delay,NULL);
    }
    return false;
}
""" + match.group(0) + r"""
static PGconn *conn(const char *str) {
    PGconn *c=PQconnectdb(str); assert(PQstatus(c)==CONNECTION_OK); return c;
}
static void ok(PGconn *c, const char *sql) {
    PGresult *r=PQexec(c,sql); assert(r && PQresultStatus(r)==PGRES_COMMAND_OK); PQclear(r);
}
static void setup(PGconn *c) {
    ok(c,"CREATE TEMP TABLE deferred_test(id int UNIQUE DEFERRABLE INITIALLY DEFERRED)");
    ok(c,"INSERT INTO deferred_test VALUES (1)");
    ok(c,"CREATE FUNCTION pg_temp.deferred_insert() RETURNS int LANGUAGE plpgsql AS "
         "'BEGIN INSERT INTO deferred_test VALUES (1); RETURN 1; END'");
}
int main(int argc, char **argv) {
    assert(argc==2); PGconn *c=conn(argv[1]); PGresult *r;
    assert(PQsendQuery(c,"SELECT 1")); r=pq_result_bounded(c,0,10000);
    assert(r && PQresultStatus(r)==PGRES_TUPLES_OK); PQclear(r);
    assert(PQsendQuery(c,"SELECT 1/0")); r=pq_result_bounded(c,0,10000);
    assert(r && PQresultStatus(r)==PGRES_FATAL_ERROR && PQtransactionStatus(c)==PQTRANS_IDLE); PQclear(r);
    setup(c);
    /* Prove the actual server emits success before the deferred-constraint
     * error raised at the implicit commit, not just a synthetic stub. */
    assert(PQsendQuery(c,"SELECT 1; INSERT INTO deferred_test VALUES (1)"));
    r=PQgetResult(c); assert(r && PQresultStatus(r)==PGRES_TUPLES_OK); PQclear(r);
    int fatal=0; while ((r=PQgetResult(c))) { if (PQresultStatus(r)==PGRES_FATAL_ERROR) fatal++; PQclear(r); }
    assert(fatal==1 && PQtransactionStatus(c)==PQTRANS_IDLE);
    puts("PROVED real PostgreSQL emitted TUPLES_OK then deferred-commit FATAL_ERROR");
    /* The actual RPC form is one SELECT. Determine separately whether this
     * server can produce a success before its deferred commit failure. */
    assert(PQsendQuery(c,"SELECT pg_temp.deferred_insert()"));
    ExecStatusType first_status; r=PQgetResult(c); assert(r);
    first_status=PQresultStatus(r); PQclear(r);
    int later_fatal=0; while ((r=PQgetResult(c))) { if (PQresultStatus(r)==PGRES_FATAL_ERROR) later_fatal++; PQclear(r); }
    assert((first_status==PGRES_TUPLES_OK && later_fatal==1) ||
           (first_status==PGRES_FATAL_ERROR && later_fatal==0));
    printf("single SELECT deferred-commit response: first=%s later_fatal=%d\n",
           PQresStatus(first_status), later_fatal);
    assert(PQsendQuery(c,"SELECT pg_temp.deferred_insert()"));
    r=pq_result_bounded(c,0,10000);
    if (r) { assert(PQresultStatus(r)==PGRES_FATAL_ERROR); PQclear(r); }
    else { PQfinish(c); c=conn(argv[1]); setup(c); }
    assert(PQsendQuery(c,"SELECT 1; INSERT INTO deferred_test VALUES (1)"));
    r=pq_result_bounded(c,0,10000); assert(!r); PQfinish(c);
    c=conn(argv[1]); assert(PQsendQuery(c,"SELECT 1; SELECT 2"));
    r=pq_result_bounded(c,0,10000); assert(!r); PQfinish(c);
    c=conn(argv[1]); assert(PQsendQuery(c,"COPY (SELECT 1) TO STDOUT"));
    r=pq_result_bounded(c,0,10000); assert(!r); PQfinish(c);
    puts("PASS single success/error preserved; additional result and COPY rejected");
    return 0;
}
"""
        with tempfile.TemporaryDirectory(prefix="raft-rpc-pg-", dir=os.environ.get("TEST_TMPDIR")) as td:
            tmp = Path(td)
            cfile, binary, data, sock = tmp / "case.c", tmp / "case", tmp / "data", tmp / "socket"
            cfile.write_text(program)
            sock.mkdir()
            build = run([compiler, "-std=c11", "-D_POSIX_C_SOURCE=200809L", "-Wall", "-Wextra",
                         "-Werror", "-I" + includedir, str(cfile), "-L" + libdir,
                         "-Wl,-rpath," + libdir, "-lpq", "-o", str(binary)])
            self.assertEqual(build.returncode, 0, build.stdout + build.stderr)
            init = run([str(Path(bindir) / "initdb"), "-D", str(data), "-U", "postgres", "-A", "trust", "--no-locale"])
            self.assertEqual(init.returncode, 0, init.stdout + init.stderr)
            pg_ctl = str(Path(bindir) / "pg_ctl")
            start = run([pg_ctl, "-D", str(data), "-l", str(tmp / "server.log"), "-w", "-t", "30", "start",
                         "-o", "-c listen_addresses='' -c unix_socket_directories=" + str(sock) + " -p 18991"])
            self.assertEqual(start.returncode, 0, start.stdout + start.stderr)
            try:
                check = run([str(binary), f"host={sock} port=18991 dbname=postgres user=postgres"])
                self.assertEqual(check.returncode, 0, check.stdout + check.stderr)
                self.assertIn("PROVED real PostgreSQL emitted", check.stdout)
                self.assertIn("PASS single success/error", check.stdout)
                print(check.stdout, end="")
            finally:
                stop = run([pg_ctl, "-D", str(data), "-m", "fast", "-w", "-t", "30", "stop"])
                if stop.returncode != 0:
                    raise AssertionError(stop.stdout + stop.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
