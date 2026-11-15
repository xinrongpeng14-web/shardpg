"""Exercise actual pristine checkpoint I/O in disposable PostgreSQL.

The node/group/baseline proof and PartWAL lock are test stubs. This tests
disk format, rejection, idempotency and injected I/O failure, not authority,
real lock ordering, Raft consensus or production fault recovery.
"""
from pathlib import Path
import os
import subprocess
import time

import psycopg2
from psycopg2 import sql

root = Path(__file__).resolve().parents[1]
base = Path(os.environ["PRISTINE_TEST_DIR"])
pgdata = Path(os.environ["PGDATA"])
base.mkdir(parents=True, exist_ok=True)
boundary = (root / "src/raft_boundary.c").read_text()
writer = (root / "src/wal/partition_wal_writer.c").read_text()
partition = (root / "src/wal/partition_wal.c").read_text()
guard = boundary[boundary.index("static int\npartwal_strict_fsync("):
                 boundary.index("/* A segment scan used to issue")]
write = writer[writer.index("static void\nwrite_checkpoint_internal("):
               writer.index("bool\nReadPartWALCheckpointOnDisk(")]
read = writer[writer.index("bool\nReadPartWALCheckpointDurable("):
              writer.index("bool\nReadPartWALCheckpoint(")]
listing = partition[partition.index("static int\npartwal_segname_cmp("):
                    partition.index("void\nCleanupPartitionWAL(")]
module = r'''
#include "postgres.h"
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/stat.h>
#include <unistd.h>
#include "access/xact.h"
#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "storage/fd.h"
#include "storage/lwlock.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "partition_wal.h"
#include "partition_wal_writer.h"
#include "partwal_pristine.h"
#include "shard_durable_io.h"
PG_MODULE_MAGIC;
void _PG_init(void) { ShardDurableIoInit(); PartWALPristineInit(); }
int shardpg_test_partwal_checkpoint_fault;
static uint64 checkpoint_tmp_seq;
static struct { LWLock *lock; } ctl = { (LWLock *) 1 };
#define PartWALCtl (&ctl)
#define LWLockHeldByMeInMode(lock, mode) ((void)(lock), (void)(mode), true)
static bool storage_held = true;
static bool lock_available = true;
static bool ShardStorageTransactionWriteHeld(Oid shard) {(void)shard; return storage_held;}
#define LWLockConditionalAcquire(lock, mode) ((void)(lock), (void)(mode), lock_available)
#define LWLockRelease(lock) ((void)(lock))
''' + listing + write + read + guard + r'''
static bool allowed, active;
static Oid expected_partition;
static RelFileNumber expected_relation;
static bool begin_scope(Oid partition, RelFileNumber *relation) {
    if (!allowed || active || partition != expected_partition) return false;
    active = true; *relation = expected_relation; return true;
}
static void end_scope(void) { active = false; }
static PartWALPristineProviderV1 provider = {
    1, sizeof(PartWALPristineProviderV1), begin_scope, end_scope
};
PG_FUNCTION_INFO_V1(test_pristine_authorize);
PG_FUNCTION_INFO_V1(test_pristine_init);
PG_FUNCTION_INFO_V1(test_pristine_state);
PG_FUNCTION_INFO_V1(test_pristine_fault);
PG_FUNCTION_INFO_V1(test_pristine_storage);
PG_FUNCTION_INFO_V1(test_pristine_lock);
PG_FUNCTION_INFO_V1(test_pristine_direct);
PG_FUNCTION_INFO_V1(test_checkpoint_update);
Datum test_pristine_authorize(PG_FUNCTION_ARGS) {
    bool installed = PG_GETARG_BOOL(0);
    allowed = PG_GETARG_BOOL(1);
    expected_partition = PG_GETARG_OID(2);
    expected_relation = PG_GETARG_OID(3);
    *find_rendezvous_variable("partdist_verified_pristine_checkpoint_v1") = installed ? &provider : NULL;
    PG_RETURN_VOID();
}
Datum test_pristine_init(PG_FUNCTION_ARGS) {
    PartWALInitializePristineCheckpoint(PG_GETARG_OID(0));
    PG_RETURN_VOID();
}
Datum test_pristine_state(PG_FUNCTION_ARGS) { PG_RETURN_BOOL(active); }
Datum test_pristine_fault(PG_FUNCTION_ARGS) {
    shardpg_test_partwal_checkpoint_fault = PG_GETARG_INT32(0);
    PG_RETURN_VOID();
}
Datum test_pristine_storage(PG_FUNCTION_ARGS) { storage_held = PG_GETARG_BOOL(0); PG_RETURN_VOID(); }
Datum test_pristine_lock(PG_FUNCTION_ARGS) { lock_available = PG_GETARG_BOOL(0); PG_RETURN_VOID(); }
Datum test_pristine_direct(PG_FUNCTION_ARGS) {
    WritePartWALCheckpointPristine(PG_GETARG_OID(0), PG_GETARG_OID(1)); PG_RETURN_VOID();
}
Datum test_checkpoint_update(PG_FUNCTION_ARGS) {
    WritePartWALCheckpoint(PG_GETARG_OID(0), PG_GETARG_OID(1), InvalidXLogRecPtr, 7); PG_RETURN_VOID();
}
'''
(base / "module.c").write_text(module)
pg_config = os.environ["PG_CONFIG"]
server = subprocess.check_output([pg_config, "--includedir-server"], text=True).strip()
client = subprocess.check_output([pg_config, "--includedir"], text=True).strip()
library = base / "module.so"
subprocess.run(["cc", "-shared", "-fPIC", "-O0", "-D_GNU_SOURCE", "-DSHARDPG_FAULT_TESTING",
                "-Werror=implicit-function-declaration", "-I" + str(root / "include"),
                "-I" + server, "-I" + client, str(base / "module.c"),
                str(root / "src/shard_durable_io.c"), "-o", str(library)], check=True)
conn = psycopg2.connect(host=os.environ.get("PGHOST", "127.0.0.1"),
                        port=int(os.environ["PGPORT"]), user="postgres", dbname="postgres")
conn.autocommit = True
cur = conn.cursor()
functions = (("test_pristine_authorize", "boolean,boolean,oid,oid", "void", "test_pristine_authorize"),
             ("test_pristine_init", "oid", "void", "test_pristine_init"),
             ("test_pristine_state", "", "boolean", "test_pristine_state"),
             ("test_pristine_wrapper", "oid", "boolean", "pg_partdist_partwal_initialize_pristine"),
             ("test_pristine_storage", "boolean", "void", "test_pristine_storage"),
             ("test_pristine_lock", "boolean", "void", "test_pristine_lock"),
             ("test_pristine_direct", "oid,oid", "void", "test_pristine_direct"),
             ("test_checkpoint_update", "oid,oid", "void", "test_checkpoint_update"),
             ("test_pristine_fault", "integer", "void", "test_pristine_fault"))
for name, args, result, symbol in functions:
    cur.execute(sql.SQL("CREATE OR REPLACE FUNCTION public.{}({}) RETURNS {} LANGUAGE C STRICT AS {}, {}").format(
        sql.Identifier(name), sql.SQL(args), sql.SQL(result), sql.Literal(str(library)), sql.Literal(symbol)))

oid = int(os.environ.get("PRISTINE_TEST_OID", "800520"))
parent = pgdata / "pg_parwal"
parent.mkdir(exist_ok=True)

def directory(shard):
    path = parent / str(shard)
    path.mkdir()
    return path

def authorize(installed, allowed, shard, relation):
    cur.execute("SELECT public.test_pristine_authorize(%s,%s,%s::oid,%s::oid)",
                (installed, allowed, shard, relation))

def init(shard):
    cur.execute("SELECT public.test_pristine_init(%s::oid)", (shard,))

def rejected(shard):
    try:
        init(shard)
    except psycopg2.Error:
        cur.execute("SELECT public.test_pristine_state()")
        assert cur.fetchone()[0] is False, "proof scope leaked on error"
    else:
        raise AssertionError("unverified or non-pristine initialization accepted")

first = directory(oid)
for name in ("test_pristine_direct", "test_checkpoint_update"):
    try:
        cur.execute("SELECT public." + name + "(%s::oid,%s::oid)", (oid, oid + 1000))
    except psycopg2.Error:
        pass
    else:
        raise AssertionError(name + " bypassed pristine authority or missing checkpoint")
    assert not (first / "checkpoint").exists()
authorize(False, False, oid, oid + 1000)
rejected(oid)
assert not (first / "checkpoint").exists()
authorize(True, False, oid, oid + 1000)
rejected(oid)
assert not (first / "checkpoint").exists()
authorize(True, True, oid, oid + 1000)
init(oid)
saved = (first / "checkpoint").read_bytes()
init(oid)
assert (first / "checkpoint").read_bytes() == saved
authorize(True, True, oid, oid + 1001)
rejected(oid)
assert (first / "checkpoint").read_bytes() == saved

second = directory(oid + 1)
(second / "000000010000000000000001").write_bytes(b"preserve existing segment")
authorize(True, True, oid + 1, oid + 1000)
rejected(oid + 1)
assert not (second / "checkpoint").exists()
assert (second / "000000010000000000000001").read_bytes() == b"preserve existing segment"

third = directory(oid + 2)
authorize(True, True, oid + 2, oid + 1000)
cur.execute("SELECT public.test_pristine_fault(3)")
rejected(oid + 2)  # rename completed, directory sync/response failed
assert (third / "checkpoint").exists()
cur.execute("SELECT public.test_pristine_fault(0)")
init(oid + 2)  # exact request re-syncs and confirms the existing checkpoint
fourth = directory(oid + 3)
authorize(False, False, oid + 3, oid + 1000)
try:
    cur.execute("SELECT public.test_pristine_wrapper(%s::oid)", (oid + 3,))
except psycopg2.Error:
    pass
else:
    raise AssertionError("SQL wrapper accepted missing proof")
authorize(True, True, oid + 3, oid + 1000)
cur.execute("SELECT public.test_pristine_storage(false)")
try:
    cur.execute("SELECT public.test_pristine_wrapper(%s::oid)", (oid + 3,))
except psycopg2.Error:
    pass
else:
    raise AssertionError("SQL wrapper accepted missing storage fence")
assert not (fourth / "checkpoint").exists()
cur.execute("SELECT public.test_pristine_storage(true)")
cur.execute("SELECT public.test_pristine_lock(false)")
try:
    cur.execute("SELECT public.test_pristine_wrapper(%s::oid)", (oid + 3,))
except psycopg2.errors.LockNotAvailable:
    pass
else:
    raise AssertionError("SQL wrapper ignored busy PartWAL lock")
assert not (fourth / "checkpoint").exists()
cur.execute("SELECT public.test_pristine_lock(true)")
cur.execute("SELECT public.test_pristine_wrapper(%s::oid)", (oid + 3,))
assert cur.fetchone()[0] is True and (fourth / "checkpoint").exists()
if os.environ.get("PRISTINE_SIGKILL") == "1":
    crash = directory(oid + 4)
    authorize(True, True, oid + 4, oid + 1000)
    cur.execute("SELECT public.test_pristine_fault(4)")
    try:
        init(oid + 4)  # test-only: SIGKILL backend after rename, before dirsync
    except psycopg2.Error:
        pass
    else:
        raise AssertionError("injected SIGKILL did not terminate the backend")
    conn.close()
    deadline = time.monotonic() + 120
    while True:
        try:
            conn = psycopg2.connect(host=os.environ.get("PGHOST", "127.0.0.1"),
                                    port=int(os.environ["PGPORT"]), user="postgres",
                                    dbname="postgres", connect_timeout=2)
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute("SELECT 1")
            break
        except psycopg2.Error:
            assert time.monotonic() < deadline, "private PostgreSQL did not recover"
            time.sleep(0.25)
    assert (crash / "checkpoint").exists(), "post-rename test checkpoint disappeared"
    authorize(True, True, oid + 4, oid + 1000)
    init(oid + 4)
    print("PASS: SIGKILL after rename; original scoped request revalidated and completed after PG restart; not a power-loss test")
print("PASS: PG pristine checkpoint rejection, exact retry and injected post-rename failure; fake proof/lock, no Raft claim")
conn.close()
