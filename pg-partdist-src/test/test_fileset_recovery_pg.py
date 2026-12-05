"""Real PG test for exact-fileset read and durable recovery probe only.

Run solely in a disposable PostgreSQL data directory. The module embeds the
production reader and durable-I/O helper; the seed function is test-only.
This does not authorize a fileset, prove transaction outcome or test Raft.
"""
from pathlib import Path
import errno
import os
import subprocess

import psycopg2

root = Path(__file__).resolve().parents[1]
base = Path(os.environ["FILESET_TEST_DIR"])
pgdata = Path(os.environ["PGDATA"])
pg_config = os.environ["PG_CONFIG"]
base.mkdir(exist_ok=True)
source = (root / "src/wal/shard_fileset.c").read_text()
path_start = source.index("static void\nFileSetPath(")
path_end = source.index("/*\n * 目录项持久化", path_start)
reader_start = source.index("static bool\nLoadShardFileSetForRecovery(")
reader_end = source.index("/* The on-disk fileset is the recovery source", reader_start)
program = r'''
#include "postgres.h"
#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include "fmgr.h"
#include "miscadmin.h"
#include "storage/fd.h"
#include "utils/array.h"
#include "catalog/pg_type_d.h"
#include "shard_fileset.h"
#include "partition_wal.h"
#include "shard_durable_io.h"
PG_MODULE_MAGIC;
void _PG_init(void) { ShardDurableIoInit(); }
#define SHARD_FILESET_FILENAME "fileset"
'''
program += source[path_start:path_end] + source[reader_start:reader_end]
register_start = source.index("static bool\nread_fileset_for_registration(")
register_end = source.index("\n}", register_start) + 2
program += source[register_start:register_end]
program += r'''
PG_FUNCTION_INFO_V1(test_fileset_registration_reload);
Datum test_fileset_registration_reload(PG_FUNCTION_ARGS) {
    Oid oid = PG_GETARG_OID(0);
    ShardFileSet fs;
    bool regular, durable;
    if (kill(MyProcPid, SIGHUP) != 0) elog(ERROR,"test reload delivery failed");
    PG_RETURN_BOOL(read_fileset_for_registration(oid, &fs, &regular, &durable) && regular && durable);
}
PG_FUNCTION_INFO_V1(test_fileset_seed);
PG_FUNCTION_INFO_V1(test_fileset_probe);
Datum test_fileset_seed(PG_FUNCTION_ARGS) {
    Oid oid = PG_GETARG_OID(0);
    bool bad = PG_GETARG_BOOL(1);
    char path[MAXPGPATH];
    ShardFileSet fs;
    int fd;
    memset(&fs, 0, sizeof(fs));
    fs.magic = bad ? 1 : SHARD_FILESET_MAGIC;
    fs.shard_oid = oid; fs.nrels = 1;
    FileSetPath(oid, path, NULL);
    fd = open(path, O_CREAT | O_TRUNC | O_WRONLY, 0600);
    if (fd < 0 || write(fd, &fs, sizeof(fs)) != sizeof(fs) || close(fd) != 0)
        ereport(ERROR, (errmsg("test fileset seed failed: %m")));
    PG_RETURN_VOID();
}
Datum test_fileset_probe(PG_FUNCTION_ARGS) {
    Oid oid = PG_GETARG_OID(0);
    ShardFileSet fs;
    bool regular, durable, loaded;
    Datum values[4];
    int saved;
    loaded = LoadShardFileSetForRecovery(oid, &fs, &regular, &durable);
    saved = errno;
    values[0] = Int32GetDatum(loaded);
    values[1] = Int32GetDatum(regular);
    values[2] = Int32GetDatum(durable);
    values[3] = Int32GetDatum(saved);
    PG_RETURN_ARRAYTYPE_P(construct_array(values, 4, INT4OID, 4, true, TYPALIGN_INT));
}
'''
(base / "test_module.c").write_text(program)
server = subprocess.check_output([pg_config, "--includedir-server"], text=True).strip()
client = subprocess.check_output([pg_config, "--includedir"], text=True).strip()
library = base / "test_module.so"
subprocess.run(["cc", "-shared", "-fPIC", "-O0", "-Werror=implicit-function-declaration",
                "-I" + str(root / "include"), "-I" + server, "-I" + client,
                str(base / "test_module.c"), str(root / "src/shard_durable_io.c"),
                "-o", str(library)], check=True)
conn = psycopg2.connect(host=os.environ.get("PGHOST", "127.0.0.1"),
                        port=int(os.environ["PGPORT"]), user="postgres", dbname="postgres")
conn.autocommit = True
c = conn.cursor()
for name, params, result, symbol in [("fileset_test_seed", "oid,boolean", "void", "test_fileset_seed"),
                                     ("fileset_test_probe", "oid", "integer[]", "test_fileset_probe"),
                                     ("fileset_test_registration_reload", "oid", "boolean", "test_fileset_registration_reload")]:
    lib = psycopg2.extensions.adapt(str(library)).getquoted().decode()
    sym = psycopg2.extensions.adapt(symbol).getquoted().decode()
    c.execute("CREATE OR REPLACE FUNCTION public." + name + "(" + params + ") RETURNS " + result +
              " LANGUAGE C STRICT AS " + lib + ", " + sym)

oid = int(os.environ.get("FILESET_TEST_OID", "800401"))
folder = pgdata / "pg_parwal" / str(oid)
folder.mkdir(parents=True, exist_ok=True)
path = folder / "fileset"


def probe():
    c.execute("SELECT public.fileset_test_probe(%s::oid)", (oid,))
    return c.fetchone()[0]


assert probe() == [0, 0, 0, errno.ENOENT]
c.execute("SELECT public.fileset_test_seed(%s::oid,false)", (oid,))
assert probe() == [1, 1, 1, 0]
original = path.read_bytes()
try:
    c.execute("SELECT public.fileset_test_registration_reload(%s::oid)", (oid,))
except psycopg2.errors.LockNotAvailable:
    pass
else:
    raise AssertionError("registration did not refuse the interrupted sync")
assert path.read_bytes() == original and probe() == [1, 1, 1, 0]
os.chmod(path, 0)
assert probe() == [0, 0, 0, errno.EACCES]
os.chmod(path, 0o600)
assert probe() == [1, 1, 1, 0]
c.execute("SELECT public.fileset_test_seed(%s::oid,true)", (oid,))
assert probe() == [0, 1, 0, errno.EILSEQ]
c.execute("SELECT public.fileset_test_seed(%s::oid,false)", (oid,))
try:
    c.execute("ALTER SYSTEM SET fsync = off")
    c.execute("SELECT pg_reload_conf()")
    for _ in range(100):
        c.execute("SHOW fsync")
        if c.fetchone()[0] == "off":
            break
        import time
        time.sleep(0.1)
    else:
        raise AssertionError("fsync=off reload did not complete")
    try:
        # The durable-I/O xact callback can reject the statement at
        # PRE_COMMIT after the reader has already reported EPERM internally.
        disabled = probe()
    except psycopg2.errors.ObjectNotInPrerequisiteState:
        print("fsync off: transaction rejected by durable-I/O PRE_COMMIT guard")
    else:
        assert disabled == [1, 1, 0, errno.EPERM]
        print("fsync off: probe returned EPERM")
finally:
    c.execute("ALTER SYSTEM RESET fsync")
    c.execute("SELECT pg_reload_conf()")
    for _ in range(100):
        c.execute("SHOW fsync")
        if c.fetchone()[0] == "on":
            break
        import time
        time.sleep(0.1)
    else:
        raise AssertionError("fsync=on reload did not complete")
assert probe() == [1, 1, 1, 0]
print("PASS: real PG exact fileset read/sync, missing, EACCES, malformed identity, fsync off/on; no rollback or Raft claim")
conn.close()
