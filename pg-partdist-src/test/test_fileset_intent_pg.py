"""Exercise the production fileset-intent reader in a disposable PG instance.

This isolates file validation only: it does not implement the control-group
provider, validate transaction outcomes, or prove end-to-end recovery.
"""
from pathlib import Path
import hashlib
import os
import struct
import subprocess

import psycopg2
from psycopg2 import sql

root = Path(__file__).resolve().parents[1]
base = Path(os.environ["FILESET_INTENT_TEST_DIR"])
pgdata = Path(os.environ["PGDATA"])
base.mkdir(parents=True, exist_ok=True)
source = (root / "src/wal/shard_fileset.c").read_text()
identity = source[source.index("static void\nfileset_intent_path("):
                  source.index("/* Even absence must be checked")]
reader = source[source.index("static bool\nfileset_intent_read("):
                source.index("/* Readers may coexist.")]
module = r'''
#include "postgres.h"
#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include "fmgr.h"
#include "miscadmin.h"
#include "access/transam.h"
#include "access/xlog.h"
#include "common/cryptohash.h"
#include "lib/stringinfo.h"
#include "port/pg_crc32c.h"
#include "partition_wal.h"
#include "shard_durable_io.h"
#include "shard_fileset_intent.h"
PG_MODULE_MAGIC;
void _PG_init(void) { ShardDurableIoInit(); }
''' + identity + reader + r'''
PG_FUNCTION_INFO_V1(test_intent_seed);
PG_FUNCTION_INFO_V1(test_intent_read);
PG_FUNCTION_INFO_V1(test_intent_require_directory);
PG_FUNCTION_INFO_V1(test_intent_digest);
Datum test_intent_seed(PG_FUNCTION_ARGS)
{
    Oid shard = PG_GETARG_OID(0);
    int mode = PG_GETARG_INT32(1);
    ShardFileSetIntentV1 intent;
    char path[MAXPGPATH];
    int fd;
    memset(&intent, 0, sizeof(intent));
    intent.magic = SHARD_FILESET_INTENT_MAGIC;
    intent.version = SHARD_FILESET_INTENT_VERSION;
    intent.bytes = sizeof(intent);
    intent.top_full_xid = 3;
    intent.sub_full_xid = 3;
    intent.after.magic = SHARD_FILESET_MAGIC;
    intent.after.shard_oid = shard;
    intent.after.nrels = 1;
    intent.after.rels[0].loc.dbOid = MyDatabaseId;
    intent.after.rels[0].loc.spcOid = 1663;
    intent.after.rels[0].loc.relNumber = shard;
    intent.proof.system_identifier = GetSystemIdentifier();
    intent.proof.group_id = intent.proof.group_generation = 1;
    intent.proof.local_incarnation = intent.proof.anchor_index = 1;
    intent.proof.anchor_term = intent.proof.node_id = 1;
    intent.proof.database_oid = MyDatabaseId;
    intent.proof.cluster_uuid[0] = 1;
    intent.proof.database_uuid[0] = 2;
    intent.proof.allocation_uuid[0] = 3;
    intent.proof.node_incarnation[0] = 4;
    intent.proof.operation_uuid[0] = 5;
    if (mode == 2) intent.proof.system_identifier ^= UINT64CONST(1);
    if (mode == 3) intent.top_full_xid = 0;
    if (mode == 4) intent.after.rels[0].loc.dbOid++;
    if (!ShardFileSetIntentDigestV1(&intent, intent.proof.transition_digest))
        ereport(ERROR, (errmsg("cannot hash test intent")));
    if (mode == 5) intent.proof.group_generation++;
    if (mode == 6) intent.proof.anchor_index++;
    if (mode == 7) intent.proof.database_uuid[0] = 0;
    if (mode == 8) intent.proof.allocation_uuid[0] = 0;
    intent.checksum = fileset_intent_checksum(&intent);
    if (mode == 1) intent.checksum ^= 1;
    fileset_intent_path(shard, path);
    fd = open(path, O_CREAT | O_TRUNC | O_WRONLY, 0600);
    if (fd < 0 || write(fd, &intent, sizeof(intent)) != sizeof(intent) || close(fd) != 0)
        ereport(ERROR, (errmsg("cannot seed test intent: %m")));
    PG_RETURN_VOID();
}
Datum test_intent_read(PG_FUNCTION_ARGS)
{
    ShardFileSetIntentV1 intent;
    PG_RETURN_BOOL(fileset_intent_read(PG_GETARG_OID(0), &intent));
}
Datum test_intent_require_directory(PG_FUNCTION_ARGS)
{
    fileset_require_existing_directory(PG_GETARG_OID(0));
    PG_RETURN_VOID();
}
Datum test_intent_digest(PG_FUNCTION_ARGS)
{
    ShardFileSetIntentV1 intent;
    bytea *result;
    if (!fileset_intent_read(PG_GETARG_OID(0), &intent)) PG_RETURN_NULL();
    result = palloc(VARHDRSZ + 32);
    SET_VARSIZE(result, VARHDRSZ + 32);
    memcpy(VARDATA(result), intent.proof.transition_digest, 32);
    PG_RETURN_BYTEA_P(result);
}
'''
(base / "module.c").write_text(module)
pg_config = os.environ["PG_CONFIG"]
server = subprocess.check_output([pg_config, "--includedir-server"], text=True).strip()
client = subprocess.check_output([pg_config, "--includedir"], text=True).strip()
library = base / "module.so"
subprocess.run(["cc", "-shared", "-fPIC", "-O0", "-Werror=implicit-function-declaration",
                "-I" + str(root / "include"), "-I" + server, "-I" + client,
                str(base / "module.c"), str(root / "src/shard_durable_io.c"),
                "-o", str(library)], check=True)
conn = psycopg2.connect(host=os.environ.get("PGHOST", "127.0.0.1"),
                        port=int(os.environ["PGPORT"]), user="postgres", dbname="postgres")
conn.autocommit = True
cur = conn.cursor()
for name, args, result, symbol in (("intent_test_seed", "oid,integer", "void", "test_intent_seed"),
                                   ("intent_test_read", "oid", "boolean", "test_intent_read"),
                                   ("intent_test_digest", "oid", "bytea", "test_intent_digest"),
                                   ("intent_test_require_directory", "oid", "void", "test_intent_require_directory")):
    cur.execute(sql.SQL("CREATE OR REPLACE FUNCTION public.{}({}) RETURNS {} "
                        "LANGUAGE C STRICT AS {}, {}").format(
        sql.Identifier(name), sql.SQL(args), sql.SQL(result), sql.Literal(str(library)), sql.Literal(symbol)))
oid = int(os.environ.get("FILESET_INTENT_TEST_OID", "800501"))
directory = pgdata / "pg_parwal" / str(oid)
directory.mkdir(parents=True, exist_ok=True)
path = directory / "fileset.intent"
missing_directory = directory.parent / str(oid + 1)
assert not missing_directory.exists() and not missing_directory.is_symlink()
try:
    cur.execute("SELECT public.intent_test_require_directory(%s::oid)", (oid + 1,))
except psycopg2.Error:
    pass
else:
    raise AssertionError("missing ParWAL directory accepted")
assert not missing_directory.exists()
cur.execute("SELECT public.intent_test_require_directory(%s::oid)", (oid,))
missing_directory.symlink_to(directory, target_is_directory=True)
try:
    cur.execute("SELECT public.intent_test_require_directory(%s::oid)", (oid + 1,))
except psycopg2.Error:
    pass
else:
    raise AssertionError("symlink ParWAL directory accepted")

def read():
    cur.execute("SELECT public.intent_test_read(%s::oid)", (oid,))
    return cur.fetchone()[0]

assert not read()
cur.execute("SELECT public.intent_test_seed(%s::oid,0)", (oid,))
assert read()
cur.execute("SELECT (pg_control_system()).system_identifier::text::numeric, (SELECT oid FROM pg_database WHERE datname=current_database())")
system_id, db_oid = cur.fetchone()
empty = struct.pack(">III", 0, 0, 0) + bytes(32 * 16)
after = (struct.pack(">III", 0x46534554, oid, 1) +
         struct.pack(">III4B", 1663, db_oid, oid, 0, 0, 0, 0) + bytes(31 * 16))
uuids = b"".join(bytes([value]) + bytes(15) for value in (1, 2, 3, 4, 5))
canonical = (b"FSI1" + struct.pack(">IQQI", 1, 3, 3, 0) + empty + after + uuids +
             struct.pack(">QQQQII", int(system_id), 1, 1, 1, 1, db_oid))
cur.execute("SELECT public.intent_test_digest(%s::oid)", (oid,))
assert bytes(cur.fetchone()[0]) == hashlib.sha256(canonical).digest(), "noncanonical digest"
for mode, name in ((1, "checksum"), (2, "system ID"), (3, "transaction ID"),
                   (4, "database OID"), (5, "digest-bound group generation"),
                   (7, "database UUID"), (8, "allocation UUID")):
    cur.execute("SELECT public.intent_test_seed(%s::oid,%s)", (oid, mode))
    try:
        read()
    except psycopg2.errors.DataCorrupted:
        pass
    else:
        raise AssertionError("invalid " + name + " accepted")
cur.execute("SELECT public.intent_test_seed(%s::oid,6)", (oid,))
assert read(), "anchor index must be excluded from the self-referential digest"
path.write_bytes(b"truncated")
try:
    read()
except psycopg2.errors.DataCorrupted:
    pass
else:
    raise AssertionError("truncated intent accepted")
path.unlink()
path.symlink_to("missing-target")
try:
    read()
except psycopg2.Error:
    pass
else:
    raise AssertionError("symlink intent accepted")
print("PASS: real PG intent reader: existing directory+sync, missing/symlink directory, absent/valid intent, bad CRC/identity/xid, truncation, symlink; no provider or recovery claim")
conn.close()
