"""Exercise the production PWRL try-lock functions in disposable PostgreSQL.

The helper compiles the exact functions from partwal_conflict.c into a
test-only module. It tests lock behavior, not Raft or physical recovery.
"""
from pathlib import Path
import os
import subprocess
import time

import psycopg2

root = Path(__file__).resolve().parents[1]
base = Path(os.environ["PWR_TEST_DIR"])
pg_config = os.environ["PG_CONFIG"]
base.mkdir(exist_ok=True)
production = (root / "src/wal/partwal_conflict.c").read_text()
start = production.index("static void\nreplay_locktag(")
end = production.index("/* Must be called with the exclusive", start)
functions = production[start:end]
boundary = (root / "src/raft_boundary.c").read_text()
guard_start = boundary.index("static void\npartwal_require_replay_exclusive(")
guard_end = boundary.index("\n}", guard_start) + 2
test_code = r'''
#include "postgres.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "storage/lock.h"
#include "storage/lmgr.h"
#include "storage/proc.h"
PG_MODULE_MAGIC;
'''
test_code += functions
test_code += boundary[guard_start:guard_end]
test_code += r'''
PG_FUNCTION_INFO_V1(test_pwr_exclusive);
PG_FUNCTION_INFO_V1(test_pwr_shared);
PG_FUNCTION_INFO_V1(test_pwr_release_exclusive);
PG_FUNCTION_INFO_V1(test_pwr_hold_shared);
PG_FUNCTION_INFO_V1(test_pwr_release_shared);
PG_FUNCTION_INFO_V1(test_pwr_boundary_exclusive);
Datum test_pwr_exclusive(PG_FUNCTION_ARGS) {
    PG_RETURN_BOOL(PartWALConflictReplayTryExclusive(PG_GETARG_OID(0)));
}
Datum test_pwr_shared(PG_FUNCTION_ARGS) {
    Oid shard = PG_GETARG_OID(0);
    bool ok = PartWALConflictReplayTryShared(shard);
    if (ok) PartWALConflictReplayUnlock(shard, false);
    PG_RETURN_BOOL(ok);
}
Datum test_pwr_release_exclusive(PG_FUNCTION_ARGS) {
    PartWALConflictReplayUnlock(PG_GETARG_OID(0), true);
    PG_RETURN_VOID();
}
Datum test_pwr_hold_shared(PG_FUNCTION_ARGS) {
    PG_RETURN_BOOL(PartWALConflictReplayTryShared(PG_GETARG_OID(0)));
}
Datum test_pwr_release_shared(PG_FUNCTION_ARGS) {
    PartWALConflictReplayUnlock(PG_GETARG_OID(0), false); PG_RETURN_VOID();
}
Datum test_pwr_boundary_exclusive(PG_FUNCTION_ARGS) {
    Oid shard = PG_GETARG_OID(0);
    partwal_require_replay_exclusive(shard);
    PartWALConflictReplayUnlock(shard, true);
    PG_RETURN_BOOL(true);
}
'''
(base / "test_module.c").write_text(test_code)
server_include = subprocess.check_output([pg_config, "--includedir-server"], text=True).strip()
client_include = subprocess.check_output([pg_config, "--includedir"], text=True).strip()
library = base / "test_module.so"
subprocess.run(["cc", "-shared", "-fPIC", "-O0", "-Werror=implicit-function-declaration",
                "-I" + server_include, "-I" + client_include, str(base / "test_module.c"),
                "-o", str(library)], check=True)

params = dict(host=os.environ.get("PGHOST", "127.0.0.1"),
              port=int(os.environ["PGPORT"]), user="postgres", dbname="postgres",
              connect_timeout=5)
a = psycopg2.connect(**params)
b = psycopg2.connect(**params)
a.autocommit = b.autocommit = True
ca, cb = a.cursor(), b.cursor()
cb.execute("SET lock_timeout = '750ms'")
for name, symbol in [("pwr_test_exclusive", "test_pwr_exclusive"),
                     ("pwr_test_shared", "test_pwr_shared"),
                     ("pwr_test_release", "test_pwr_release_exclusive"),
                     ("pwr_test_hold_shared", "test_pwr_hold_shared"),
                     ("pwr_test_release_shared", "test_pwr_release_shared"),
                     ("pwr_test_boundary_exclusive", "test_pwr_boundary_exclusive")]:
    result = "void" if name in ("pwr_test_release", "pwr_test_release_shared") else "boolean"
    lib_literal = psycopg2.extensions.adapt(str(library)).getquoted().decode()
    symbol_literal = psycopg2.extensions.adapt(symbol).getquoted().decode()
    cb.execute("CREATE OR REPLACE FUNCTION public." + name + "(oid) RETURNS " + result +
               " LANGUAGE C STRICT AS " + lib_literal + ", " + symbol_literal)
ca.execute("SELECT public.pwr_test_exclusive(800301)")
assert ca.fetchone()[0] is True
before = time.monotonic()
cb.execute("SELECT public.pwr_test_shared(800301), public.pwr_test_shared(800302)")
assert cb.fetchone() == (False, True)
assert time.monotonic() - before < 5, "try-lock unexpectedly blocked"
ca.execute("SELECT public.pwr_test_release(800301)")
cb.execute("SELECT public.pwr_test_shared(800301)")
assert cb.fetchone()[0] is True
ca.execute("SELECT public.pwr_test_hold_shared(800301)")
assert ca.fetchone()[0] is True
before = time.monotonic()
try:
    cb.execute("SELECT public.pwr_test_boundary_exclusive(800301)")
except psycopg2.errors.LockNotAvailable:
    pass
else:
    raise AssertionError("boundary accepted replay lock contention")
assert time.monotonic() - before < 5, "boundary waited while holding Raft transition"
ca.execute("SELECT public.pwr_test_release_shared(800301)")
cb.execute("SELECT public.pwr_test_boundary_exclusive(800301)")
assert cb.fetchone()[0] is True
ca.execute("SELECT pg_backend_pid(), public.pwr_test_exclusive(800301)")
pid, locked = ca.fetchone()
assert locked
cb.execute("SELECT pg_terminate_backend(%s)", (pid,))
assert cb.fetchone()[0]
deadline = time.monotonic() + 10
while True:
    cb.execute("SELECT public.pwr_test_shared(800301)")
    if cb.fetchone()[0]:
        break
    assert time.monotonic() < deadline, "backend exit did not release PWRL"
    time.sleep(0.1)
a.close()
b.close()
print("PASS: real PostgreSQL PWRL contention, independent shard, release and backend termination; no Raft or crash claim")
