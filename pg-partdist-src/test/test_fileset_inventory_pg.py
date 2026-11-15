"""Test actual startup inventory ordering in a disposable PostgreSQL backend.

The authoritative provider and per-shard registrar are deliberately test
stubs. This checks local enumeration and pre-publication failure behavior,
not control-group freshness, real locking, or cluster recovery.
"""
from pathlib import Path
import os
import subprocess

import psycopg2
from psycopg2 import sql

root = Path(__file__).resolve().parents[1]
base = Path(os.environ["FILESET_INVENTORY_TEST_DIR"])
base.mkdir(parents=True, exist_ok=True)
source = (root / "src/wal/shard_fileset.c").read_text()
start = source.index("void\nLoadAllShardFileSets(void)")
end = source.index("/* ================================================================== */", start)
module = r'''
#include "postgres.h"
#include <dirent.h>
#include <errno.h>
#include <limits.h>
#include <sys/stat.h>
#include "fmgr.h"
#include "miscadmin.h"
#include "nodes/pg_list.h"
#include "storage/fd.h"
#include "utils/builtins.h"
#include "partition_wal.h"
#include "shard_fileset_intent.h"
PG_MODULE_MAGIC;
static int mode, seen, published;
static bool scope, fenced;
static bool begin_inventory(void) { scope = true; fenced = true; return true; }
static bool inventory_note(Oid shard) {
    if (!scope || (shard != 101 && shard != 102)) return false;
    if (seen & (shard == 101 ? 1 : 2)) return false;
    seen |= shard == 101 ? 1 : 2; return true;
}
static bool complete_inventory(bool missing) {
    if (!scope || published != 0) return false;
    if (mode == 2) return missing && seen == 0;
    return !missing && seen == 3;
}
static bool fileset_stage_ready(void) { return scope; }
static void end_inventory(void) { scope = false; }
static ShardFileSetIntentProviderV1 provider = {
    .begin_inventory = begin_inventory, .inventory_note = inventory_note,
    .complete_inventory = complete_inventory, .fileset_stage_ready = fileset_stage_ready,
    .end_inventory = end_inventory
};
static const ShardFileSetIntentProviderV1 *fileset_intent_provider(void) {
    if (mode == 4) ereport(ERROR, (errmsg("test provider unavailable")));
    return &provider;
}
static void LoadAndRegisterShardFileSet(Oid shard) {
    if (!scope || (shard != 101 && shard != 102)) elog(ERROR, "test scope absent");
    if (mode == 5 && published == 1) elog(ERROR, "test interrupted fileset publication");
    published++;
}
''' + source[start:end] + r'''
PG_FUNCTION_INFO_V1(test_inventory_run);
PG_FUNCTION_INFO_V1(test_inventory_state);
Datum test_inventory_run(PG_FUNCTION_ARGS) {
    char *volatile olddir = DataDir;
    char *directory = text_to_cstring(PG_GETARG_TEXT_PP(0));
    mode = PG_GETARG_INT32(1); seen = published = 0; scope = false; fenced = true;
    PG_TRY(); { DataDir = directory; LoadAllShardFileSets(); }
    PG_FINALLY(); { DataDir = olddir; }
    PG_END_TRY();
    PG_RETURN_INT32(published);
}
Datum test_inventory_state(PG_FUNCTION_ARGS) {
    PG_RETURN_INT32((fenced ? 10000 : 0) + published * 10 + (scope ? 1 : 0));
}
'''
(base / "module.c").write_text(module)
pg_config = os.environ["PG_CONFIG"]
server = subprocess.check_output([pg_config, "--includedir-server"], text=True).strip()
client = subprocess.check_output([pg_config, "--includedir"], text=True).strip()
library = base / "module.so"
subprocess.run(["cc", "-shared", "-fPIC", "-O0", "-Werror=implicit-function-declaration",
                "-I" + str(root / "include"), "-I" + server, "-I" + client,
                str(base / "module.c"), "-o", str(library)], check=True)
conn = psycopg2.connect(host=os.environ.get("PGHOST", "127.0.0.1"),
                        port=int(os.environ["PGPORT"]), user="postgres", dbname="postgres")
conn.autocommit = True
cur = conn.cursor()
for name, args, result, symbol in (("test_inventory_run", "text,integer", "integer", "test_inventory_run"),
                                   ("test_inventory_state", "", "integer", "test_inventory_state")):
    cur.execute(sql.SQL("CREATE OR REPLACE FUNCTION public.{}({}) RETURNS {} "
                        "LANGUAGE C STRICT AS {}, {}").format(
        sql.Identifier(name), sql.SQL(args), sql.SQL(result), sql.Literal(str(library)), sql.Literal(symbol)))

def case(name, dirs, mode, expected, symlink=False, root_symlink=False, partial=0):
    data = base / name
    data.mkdir()
    parwal = data / "pg_parwal"
    if dirs is not None:
        if root_symlink:
            target = data / "alternate"
            target.mkdir()
            parwal.symlink_to(target, target_is_directory=True)
        else:
            parwal.mkdir()
        for value in dirs:
            if symlink and value == "101":
                (parwal / value).symlink_to(data, target_is_directory=True)
            else:
                (parwal / value).mkdir()
    try:
        cur.execute("SELECT public.test_inventory_run(%s,%s)", (str(data), mode))
        value = cur.fetchone()[0]
    except psycopg2.Error as exc:
        if expected is not None:
            raise
        cur.execute("SELECT public.test_inventory_state()")
        assert cur.fetchone()[0] == 10000 + partial * 10, "failure lost the fence, leaked scope, or published unexpectedly"
        print(name + ": rejected " + exc.pgcode)
    else:
        assert expected is not None and value == expected, (name, value, expected)
        cur.execute("SELECT public.test_inventory_state()")
        assert cur.fetchone()[0] == 10000 + expected * 10, "scope was not released or recovery fence cleared"
        print(name + ": accepted " + str(value))

case("complete", ["101", "102"], 0, 2)
case("missing_shard", ["101"], 0, None)
case("unexpected_shard", ["101", "102", "103"], 0, None)
case("symlink", ["101", "102"], 0, None, symlink=True)
case("symlink_root", ["101", "102"], 0, None, root_symlink=True)
case("noncanonical_name", ["00101", "102"], 0, None)
case("missing_root_with_history", None, 0, None)
case("missing_root_without_history", None, 2, 0)
case("missing_provider", ["101", "102"], 4, None)
case("interrupted_publication", ["101", "102"], 5, None, partial=1)
print("PASS: actual inventory function with fake provider/registrar; no authority, concurrency or Raft claim")
conn.close()
