"""Test the actual boundary directory guard in a disposable PG instance.

This is a filesystem component test, not a Raft or replica recovery test.
"""
from pathlib import Path
import os
import subprocess

import psycopg2
from psycopg2 import sql

root = Path(__file__).resolve().parents[1]
base = Path(os.environ["PARWAL_DIRECTORY_TEST_DIR"])
pgdata = Path(os.environ["PGDATA"])
base.mkdir(parents=True, exist_ok=True)
source = (root / "src/raft_boundary.c").read_text()
conflict = (root / "src/wal/partwal_conflict.c").read_text()
start = source.index("static int\npartwal_strict_fsync(")
end = source.index("static bool pristine_scope_active", start)
scan_type = conflict[conflict.index("typedef struct SegmentScan"):
                     conflict.index("} SegmentScan;") + len("} SegmentScan;")]
sync = conflict[conflict.index("static int\nconflict_strict_fsync("):
                conflict.index("static int\nconflict_strict_fsync_dir(")]
io = conflict[conflict.index("static void\nread_exact_at("):
              conflict.index("static uint32\nreplay_marker_checksum(")]
scan = conflict[conflict.index("static SegmentScan\nscan_segment("):
                conflict.index("static SegmentScan\nscan_all_segments(")]
module = r'''
#include "postgres.h"
#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include "fmgr.h"
#include "miscadmin.h"
#include "storage/fd.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "partition_wal.h"
#include "partition_wal_header.h"
#include "shard_durable_io.h"
#define COPY_CHUNK 65536
PG_MODULE_MAGIC;
void _PG_init(void) { ShardDurableIoInit(); }
''' + source[start:end] + scan_type + sync + io + scan + r'''
PG_FUNCTION_INFO_V1(test_parwal_existing_directory);
PG_FUNCTION_INFO_V1(test_parwal_segment);
PG_FUNCTION_INFO_V1(test_conflict_segment);
Datum test_parwal_existing_directory(PG_FUNCTION_ARGS) {
    PartWALRequireExistingDirectory(PG_GETARG_OID(0));
    PG_RETURN_VOID();
}
Datum test_parwal_segment(PG_FUNCTION_ARGS) {
    char *path = text_to_cstring(PG_GETARG_TEXT_PP(0));
    struct stat st;
    int fd = partwal_open_verified_segment(path, &st);
    CloseTransientFile(fd);
    PG_RETURN_VOID();
}
Datum test_conflict_segment(PG_FUNCTION_ARGS) {
    char *path = text_to_cstring(PG_GETARG_TEXT_PP(0));
    (void) scan_segment(path, PG_GETARG_OID(1), 0, -1, NULL);
    PG_RETURN_VOID();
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
cur.execute(sql.SQL("CREATE OR REPLACE FUNCTION public.test_parwal_existing_directory(oid) "
                    "RETURNS void LANGUAGE C STRICT AS {}, 'test_parwal_existing_directory'").format(sql.Literal(str(library))))
cur.execute(sql.SQL("CREATE OR REPLACE FUNCTION public.test_parwal_segment(text) "
                    "RETURNS void LANGUAGE C STRICT AS {}, 'test_parwal_segment'").format(sql.Literal(str(library))))
cur.execute(sql.SQL("CREATE OR REPLACE FUNCTION public.test_conflict_segment(text,oid) "
                    "RETURNS void LANGUAGE C STRICT AS {}, 'test_conflict_segment'").format(sql.Literal(str(library))))
oid = int(os.environ.get("PARWAL_DIRECTORY_TEST_OID", "800510"))
parent = pgdata / "pg_parwal"
parent.mkdir(exist_ok=True)
path = parent / str(oid)
assert not path.exists() and not path.is_symlink()
try:
    cur.execute("SELECT public.test_parwal_existing_directory(%s::oid)", (oid,))
except psycopg2.Error:
    pass
else:
    raise AssertionError("missing directory accepted")
assert not path.exists()
path.symlink_to(parent, target_is_directory=True)
try:
    cur.execute("SELECT public.test_parwal_existing_directory(%s::oid)", (oid,))
except psycopg2.Error:
    pass
else:
    raise AssertionError("symlink directory accepted")
path.unlink()
path.mkdir()
cur.execute("SELECT public.test_parwal_existing_directory(%s::oid)", (oid,))
segment = path / "000000010000000000000001"
segment.write_bytes(b"preserve")
cur.execute("SELECT public.test_parwal_segment(%s)", (str(segment),))
hardlink = path / "hardlink"
os.link(segment, hardlink)
try:
    cur.execute("SELECT public.test_parwal_segment(%s)", (str(segment),))
except psycopg2.errors.DataCorrupted:
    pass
else:
    raise AssertionError("hard-linked segment accepted")
assert segment.read_bytes() == b"preserve"
hardlink.unlink()
symlink = path / "segment-link"
symlink.symlink_to(segment)
try:
    cur.execute("SELECT public.test_parwal_segment(%s)", (str(symlink),))
except psycopg2.Error:
    pass
else:
    raise AssertionError("symlink segment accepted")
assert segment.read_bytes() == b"preserve"
conflict_segment = path / "000000010000000000000002"
conflict_segment.write_bytes(b"")
cur.execute("SELECT public.test_conflict_segment(%s,%s::oid)", (str(conflict_segment), oid))
conflict_link = path / "conflict-hardlink"
os.link(conflict_segment, conflict_link)
try:
    cur.execute("SELECT public.test_conflict_segment(%s,%s::oid)", (str(conflict_segment), oid))
except psycopg2.errors.DataCorrupted:
    pass
else:
    raise AssertionError("conflict scanner accepted a hard-linked segment")
assert conflict_segment.read_bytes() == b""
conflict_link.unlink()
conflict_link.symlink_to(conflict_segment)
try:
    cur.execute("SELECT public.test_conflict_segment(%s,%s::oid)", (str(conflict_link), oid))
except psycopg2.Error:
    pass
else:
    raise AssertionError("conflict scanner accepted a symlink segment")
print("PASS: PG directory and segment guards reject missing/symlink/hardlink without mutation; no Raft claim")
conn.close()
