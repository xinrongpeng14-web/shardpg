"""Test actual deferred-sync SQL boundary in a disposable PG backend.

The provider, lock and flush are stubs. This verifies call ordering and error
cleanup, not real Raft authorization, concurrent locking or durability.
"""
from pathlib import Path
import os
import subprocess

import psycopg2
from psycopg2 import sql

root = Path(__file__).resolve().parents[1]
base = Path(os.environ["DEFER_SCOPE_TEST_DIR"])
base.mkdir(parents=True, exist_ok=True)
source = (root / "src/raft_boundary.c").read_text()
start = source.index("static void\npartwal_require_deferred_scope(")
end = source.index("PG_FUNCTION_INFO_V1(pg_partdist_follower_set_applied_part_lsn)", start)
module = r'''
#include "postgres.h"
#include "fmgr.h"
#include "miscadmin.h"
PG_MODULE_MAGIC;
static bool scope, available, locked, fail_end;
static int begins, ends;
static struct { void *lock; } ctl = {(void*)1};
#define PartWALCtl (&ctl)
#define LW_EXCLUSIVE 1
static bool lock_take(void *lock, int mode) {
    (void)lock; (void)mode; if (!available) return false; locked = true; return true;
}
static void lock_drop(void *lock) {(void)lock; locked = false;}
#define LWLockConditionalAcquire(lock, mode) lock_take(lock, mode)
#define LWLockRelease(lock) lock_drop(lock)
static void PartWALDeferSyncBegin(void) { begins++; }
static bool PartWALConflictReplayTryExclusive(Oid shard) {(void)shard; return true;}
static int PartWALDeferSyncEnd(void) {
    if (!locked) elog(ERROR,"flush without lock");
    if (fail_end) elog(ERROR,"injected deferred sync failure");
    ends++; return 3;
}
PG_FUNCTION_INFO_V1(pg_partdist_partwal_defer_sync_begin);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_defer_sync_end);
''' + source[start:end] + r'''
static bool proof(void) { return scope; }
PG_FUNCTION_INFO_V1(test_defer_config);
PG_FUNCTION_INFO_V1(test_defer_state);
Datum test_defer_config(PG_FUNCTION_ARGS) {
    scope=PG_GETARG_BOOL(0); available=PG_GETARG_BOOL(1); fail_end=PG_GETARG_BOOL(2);
    *find_rendezvous_variable("partdist_verified_deferred_sync_scope_v1") = scope ? (void*)proof : NULL;
    PG_RETURN_VOID();
}
Datum test_defer_state(PG_FUNCTION_ARGS) { PG_RETURN_INT32(begins*100 + ends*10 + (locked ? 1 : 0)); }
'''
(base / "module.c").write_text(module)
pg_config = os.environ["PG_CONFIG"]
server = subprocess.check_output([pg_config, "--includedir-server"], text=True).strip()
client = subprocess.check_output([pg_config, "--includedir"], text=True).strip()
library = base / "module.so"
subprocess.run(["cc", "-shared", "-fPIC", "-O0", "-Werror=implicit-function-declaration",
                "-I" + server, "-I" + client, str(base / "module.c"), "-o", str(library)], check=True)
conn = psycopg2.connect(host=os.environ.get("PGHOST", "127.0.0.1"),
                        port=int(os.environ["PGPORT"]), user="postgres", dbname="postgres")
conn.autocommit = True
cur = conn.cursor()
functions = (("test_defer_config", "boolean,boolean,boolean", "void", "test_defer_config"),
             ("test_defer_state", "", "integer", "test_defer_state"),
             ("test_defer_begin", "", "boolean", "pg_partdist_partwal_defer_sync_begin"),
             ("test_defer_end", "", "integer", "pg_partdist_partwal_defer_sync_end"))
for name, args, result, symbol in functions:
    cur.execute(sql.SQL("CREATE OR REPLACE FUNCTION public.{}({}) RETURNS {} LANGUAGE C AS {}, {}").format(
        sql.Identifier(name), sql.SQL(args), sql.SQL(result), sql.Literal(str(library)), sql.Literal(symbol)))

def config(scope, available, fail):
    cur.execute("SELECT public.test_defer_config(%s,%s,%s)", (scope, available, fail))

def reject(name, expected):
    try:
        cur.execute("SELECT public." + name + "()")
    except psycopg2.Error:
        cur.execute("SELECT public.test_defer_state()")
        assert cur.fetchone()[0] == expected, "incorrect counters or leaked lock"
    else:
        raise AssertionError(name + " unexpectedly succeeded")

config(False, True, False)
reject("test_defer_begin", 0)
config(True, False, False)
cur.execute("SELECT public.test_defer_begin()")
reject("test_defer_end", 100)
config(True, True, True)
reject("test_defer_end", 100)
config(True, True, False)
cur.execute("SELECT public.test_defer_end()")
assert cur.fetchone()[0] == 3
cur.execute("SELECT public.test_defer_state()")
assert cur.fetchone()[0] == 110
print("PASS: PG deferred-sync scope, busy lock and exception cleanup; fake proof/lock/flush, no Raft claim")
conn.close()
