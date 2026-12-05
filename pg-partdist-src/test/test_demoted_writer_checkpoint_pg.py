"""Exercise the production demotion checkpoint with actual PostgreSQL relation locks."""
from contextlib import closing
from pathlib import Path
import os
import subprocess

import psycopg2


root = Path(__file__).resolve().parents[1]
build = Path(os.environ["DEMOTION_TEST_DIR"])
build.mkdir(exist_ok=True)
pg_config = os.environ["PG_CONFIG"]
source = (root / "src/wal/shard_fileset.c").read_text()
start = source.index("static void\nshard_checkpoint_demoted_writer(")
end = source.index("\nstatic void\nShardPromotedMarkWriteUnlocked", start)
module = r"""
#include "postgres.h"
#include "fmgr.h"
#include "access/relation.h"
#include "access/xlog.h"
#include "catalog/pg_control.h"
#include "common/controldata_utils.h"
#include "miscadmin.h"
#include "postmaster/bgwriter.h"
#include "storage/fd.h"
#include "storage/lmgr.h"
#include "utils/rel.h"
PG_MODULE_MAGIC;
"""
module += source[start:end]
module += r"""
PG_FUNCTION_INFO_V1(test_demoted_checkpoint);
Datum test_demoted_checkpoint(PG_FUNCTION_ARGS) {
    shard_checkpoint_demoted_writer(PG_GETARG_OID(0));
    PG_RETURN_VOID();
}
PG_FUNCTION_INFO_V1(test_demoted_hold);
Datum test_demoted_hold(PG_FUNCTION_ARGS) {
    LockRelationOid(PG_GETARG_OID(0), RowExclusiveLock);
    PG_RETURN_VOID();
}
"""
code = build / "native.c"
lib = build / "native.so"
code.write_text(module)
inc = subprocess.check_output([pg_config, "--includedir-server"], text=True).strip()
subprocess.run(["cc", "-shared", "-fPIC", "-O0", "-Werror=implicit-function-declaration",
                "-I" + inc, str(code), "-o", str(lib)], check=True)

with closing(psycopg2.connect(dbname="postgres", user="postgres")) as tester, \
     closing(psycopg2.connect(dbname="postgres", user="postgres")) as holder:
    tester.autocommit = True
    with tester.cursor() as cur, holder.cursor() as peer:
        cur.execute("CREATE SCHEMA demote_test")
        for name in ("test_demoted_checkpoint", "test_demoted_hold"):
            cur.execute("CREATE FUNCTION demote_test." + name +
                        "(oid) RETURNS void AS %s,%s LANGUAGE C STRICT", (str(lib), name))
        cur.execute("CREATE TABLE demote_test.accounts(id int PRIMARY KEY, balance int, memo text)")
        cur.execute("INSERT INTO demote_test.accounts VALUES(1,1000,'existing row')")
        cur.execute("CHECKPOINT")
        cur.execute("UPDATE demote_test.accounts SET balance=balance-10 WHERE id=1")
        cur.execute("SELECT pg_current_wal_insert_lsn()::text")
        origin, = cur.fetchone()
        cur.execute("SELECT c.oid, i.indexrelid, c.reltoastrelid, t.indexrelid "
                    "FROM pg_class c JOIN pg_index i ON i.indrelid=c.oid "
                    "JOIN pg_index t ON t.indrelid=c.reltoastrelid "
                    "WHERE c.oid='demote_test.accounts'::regclass")
        heap, index, toast, toast_index = cur.fetchone()
        for relation in (heap, index, toast, toast_index):
            peer.execute("SELECT demote_test.test_demoted_hold(%s::oid)", (relation,))
            peer.execute("SELECT granted FROM pg_locks WHERE pid=pg_backend_pid() "
                         "AND relation=%s AND mode='RowExclusiveLock'", (relation,))
            assert peer.fetchall() == [(True,)]
            try:
                cur.execute("SELECT demote_test.test_demoted_checkpoint(%s::oid)", (heap,))
            except psycopg2.errors.LockNotAvailable as error:
                assert str(relation) in error.diag.message_primary
                print("native relation", relation, "blocked with", error.pgcode)
            else:
                raise AssertionError(("native writer was still holding a conflicting lock", relation))
            holder.rollback()
        cur.execute("SELECT demote_test.test_demoted_checkpoint(%s::oid)", (heap,))
        cur.execute("SELECT redo_lsn::text,redo_lsn >= %s::pg_lsn FROM pg_control_checkpoint()", (origin,))
        redo, covered = cur.fetchone()
        assert covered
        cur.execute("SELECT balance FROM demote_test.accounts WHERE id=1")
        assert cur.fetchall() == [(990,)]
        print("local WAL end", origin, "covered by persisted checkpoint redo", redo)
        cur.execute("DROP SCHEMA demote_test CASCADE")
