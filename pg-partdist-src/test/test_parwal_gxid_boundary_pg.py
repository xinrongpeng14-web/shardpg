"""Real PG SQL/GXID boundary test with a deliberately fake RDL verifier.

Exercises the production exact-permit and single-record boundary only. It
does not test Raft provenance, storage, replication, or recovery.
"""
from pathlib import Path
import os
import subprocess

import psycopg2
from psycopg2 import sql

root = Path(__file__).resolve().parents[1]
base = Path(os.environ["PARWAL_GXID_TEST_DIR"])
base.mkdir(parents=True, exist_ok=True)
source = (root / "src/raft_boundary.c").read_text()
permit = source[source.index("typedef bool (*PartWALRecordPermitFn)"):
                source.index("typedef bool (*PartWALConflictPermitFn)")]
start = source.index("static Datum\npg_partdist_partwal_verify_and_sync_record_storage_impl(")
end = source.index("/* Raft calls this only", start)
impl = source[start:end]
foreign_start = source.index("static Datum\npg_partdist_partwal_verify_foreign_and_sync_record_storage_impl(")
foreign_end = source.index("static Datum\npg_partdist_partwal_foreign_marker_state_storage_impl(", foreign_start)
foreign_impl = source[foreign_start:foreign_end]
module = r'''
#include "postgres.h"
#include "fmgr.h"
#include "access/htup_details.h"
#include "access/xlogdefs.h"
#include "miscadmin.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/pg_lsn.h"
#include <string.h>
PG_MODULE_MAGIC;
typedef uint64 GlobalTransactionId;
static struct { void *lock; } ctl = { (void *) 1 };
static void *dummy_lock;
#define PartWALCtl (&ctl)
#define LW_EXCLUSIVE 1
#define LWLockAcquire(lock, mode) ((void) (lock), (void) (mode))
#define LWLockRelease(lock) ((void) (lock))
#define PARTWAL_FLAG_DATA 1
#define PARTWAL_FLAG_MARKER 2
#define PARTWAL_FLAG_CTRL 4
#define PARTWAL_FLAG_DTX 8
static bool foreign_marker, require_foreign;
static void partwal_require_replay_exclusive(Oid shard) {(void)shard;}
static void PartWALConflictReplayUnlock(Oid shard, bool exclusive) {(void)shard; (void)exclusive;}
static void ShardForeignMarkWrite(Oid shard, bool value) {(void)shard; foreign_marker=value;}
static void ShardReplicaNoteForeignAppend(Oid shard) {(void)shard; if (!foreign_marker) elog(ERROR,"marker order");}
static void PartWALConflictRecoveryBegin(void) {}
static void PartWALConflictRecoveryEnd(void) {}
static uint64 verified_gxid;
static uint64 partwal_verify_and_sync_locked(Oid shard, uint64 plsn, XLogRecPtr lsn,
   uint8 rmid, uint8 info, uint8 flags, GlobalTransactionId gxid,
   const char *bytes, uint32 len) {
   (void)shard; (void)lsn; (void)rmid; (void)info; (void)flags; (void)bytes; (void)len;
   if (require_foreign && !foreign_marker) elog(ERROR,"missing foreign marker before write");
   verified_gxid = gxid; return plsn;
}
''' + permit + impl + foreign_impl + r'''
static uint64 expected_gxid;
static uint8 expected_flags;
static bool exact(Oid shard, uint64 plsn, XLogRecPtr lsn, uint8 rmid, uint8 info,
                  uint8 flags, uint64 gxid, const char *bytes, uint32 len) {
    return shard==123 && plsn==1 && lsn==0 && rmid==0 && info==0 && flags==expected_flags &&
           gxid==expected_gxid && len==1 && bytes && bytes[0]=='x';
}
PG_FUNCTION_INFO_V1(test_gxid_authorize);
PG_FUNCTION_INFO_V1(test_gxid_record);
PG_FUNCTION_INFO_V1(test_gxid_verified);
PG_FUNCTION_INFO_V1(test_foreign_authorize);
PG_FUNCTION_INFO_V1(test_foreign_record);
Datum test_gxid_authorize(PG_FUNCTION_ARGS) {
    void **slot = find_rendezvous_variable("partdist_verified_parwal_record_v1");
    expected_gxid = (uint64) PG_GETARG_INT64(1);
    expected_flags = 1; require_foreign = false;
    *slot = PG_GETARG_BOOL(0) ? (void *) exact : NULL;
    PG_RETURN_VOID();
}
Datum test_gxid_record(PG_FUNCTION_ARGS) {
    return pg_partdist_partwal_verify_and_sync_record_storage_impl(fcinfo);
}
Datum test_gxid_verified(PG_FUNCTION_ARGS) { PG_RETURN_INT64((int64) verified_gxid); }
Datum test_foreign_authorize(PG_FUNCTION_ARGS) {
    void **one = find_rendezvous_variable("partdist_verified_parwal_record_v1");
    void **two = find_rendezvous_variable("partdist_verified_foreign_record_v1");
    expected_gxid = (uint64) PG_GETARG_INT64(1);
    expected_flags = (uint8) PG_GETARG_INT32(2);
    *one = (void *) exact;
    *two = PG_GETARG_BOOL(0) ? (void *) exact : NULL;
    foreign_marker = false; require_foreign = true;
    PG_RETURN_VOID();
}
Datum test_foreign_record(PG_FUNCTION_ARGS) {
    return pg_partdist_partwal_verify_foreign_and_sync_record_storage_impl(fcinfo);
}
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
functions = (("test_gxid_authorize", "boolean,bigint", "void", "test_gxid_authorize"),
             ("test_gxid_record", "oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea", "bigint", "test_gxid_record"),
             ("test_foreign_authorize", "boolean,bigint,integer", "void", "test_foreign_authorize"),
             ("test_foreign_record", "oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea", "bigint", "test_foreign_record"),
             ("test_gxid_verified", "", "bigint", "test_gxid_verified"))
for name, args, result, symbol in functions:
    cur.execute(sql.SQL("CREATE OR REPLACE FUNCTION public.{}({}) RETURNS {} "
                        "LANGUAGE C STRICT AS {}, {}").format(
        sql.Identifier(name), sql.SQL(args), sql.SQL(result), sql.Literal(str(library)), sql.Literal(symbol)))

def record(gxid):
    cur.execute("SELECT public.test_gxid_record(123,1,'0/0',0,0,1,%s,decode('78','hex'))", (gxid,))
    return cur.fetchone()[0]

for gxid in (-(1 << 63), -1, 0, 1, (1 << 63) - 1):
    cur.execute("SELECT public.test_gxid_authorize(true,%s)", (gxid,))
    assert record(gxid) == 1
    cur.execute("SELECT public.test_gxid_verified()")
    assert cur.fetchone()[0] == gxid
cur.execute("SELECT public.test_gxid_authorize(true,-1)")
try:
    record(-(1 << 63))
except psycopg2.errors.InsufficientPrivilege:
    pass
else:
    raise AssertionError("mismatched exact proof accepted")
cur.execute("SELECT public.test_gxid_authorize(false,-1)")
try:
    record(-1)
except psycopg2.errors.InsufficientPrivilege:
    pass
else:
    raise AssertionError("missing exact proof accepted")
for flags in (0, 1, 2):
    cur.execute("SELECT public.test_foreign_authorize(true,-1,%s)", (flags,))
    cur.execute("SELECT public.test_foreign_record(123,1,'0/0',0,0,%s,-1,decode('78','hex'))", (flags,))
    assert cur.fetchone()[0] == 1
for flags in (3, 16, 17):
    cur.execute("SELECT public.test_foreign_authorize(true,-1,%s)", (flags,))
    try:
        cur.execute("SELECT public.test_foreign_record(123,1,'0/0',0,0,%s,-1,decode('78','hex'))", (flags,))
    except psycopg2.Error:
        pass
    else:
        raise AssertionError("unknown or mixed flags accepted")
cur.execute("SELECT public.test_foreign_authorize(true,-1,17)")
try:
    cur.execute("SELECT public.test_gxid_record(123,1,'0/0',0,0,17,-1,decode('78','hex'))")
except psycopg2.Error as exc:
    assert "invalid RDL record fields" in str(exc)
else:
    raise AssertionError("ordinary verifier accepted unknown flags")
cur.execute("SELECT public.test_foreign_authorize(false,-1,0)")
try:
    cur.execute("SELECT public.test_foreign_record(123,1,'0/0',0,0,0,-1,decode('78','hex'))")
except psycopg2.errors.InsufficientPrivilege:
    pass
else:
    raise AssertionError("foreign record without foreign proof accepted")
print("PASS: PG GXID bits and legacy DATA=0 boundary, exact proof and foreign-marker ordering; fake proof/storage, no Raft claim")
conn.close()
