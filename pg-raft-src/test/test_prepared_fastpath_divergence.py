"""Exercise the installed classifier against actual PostgreSQL CLOG and GXACTs.

Uses a private postmaster. Only the ParWAL record and shard/participant catalogs
are fixtures. Set PG_BINDIR to the PostgreSQL bin directory if needed.
"""
import os
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
install = (root / "sql/pg_raft--1.0.sql").read_text()
start = install.index("CREATE OR REPLACE FUNCTION pg_raft_check_fastpath_divergence(")
body = install[start:install.index("$div$;", start) + len("$div$;")]
body = body.replace("FUNCTION pg_raft_check", "FUNCTION partdist.pg_raft_check", 1)
assert body in (root / "sql/local_primary_recovery.sql").read_text()

bindir = os.getenv("PG_BINDIR")
if not bindir:
    bindir = subprocess.check_output(["pg_config", "--bindir"], text=True).strip()
bindir = Path(bindir)

with tempfile.TemporaryDirectory(prefix="pg-fastpath-") as tmp:
    data = Path(tmp) / "data"
    subprocess.run([bindir / "initdb", "-A", "trust", "--no-locale", "-D", data],
                   check=True, stdout=subprocess.DEVNULL)
    with (data / "postgresql.conf").open("a") as conf:
        conf.write(f"\nlisten_addresses=''\nunix_socket_directories='{tmp}'\n"
                   "max_prepared_transactions=8\n")
    ctl = [bindir / "pg_ctl", "-D", data, "-w"]
    subprocess.run(ctl + ["-l", Path(tmp) / "server.log", "start"], check=True,
                   stdout=subprocess.DEVNULL)

    def sql(stmt):
        return subprocess.check_output(
            [bindir / "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", tmp,
             "-d", "postgres"], input=stmt, text=True).strip()

    try:
        sql("""
            CREATE SCHEMA partdist;
            CREATE TABLE pg_dist_local_group(groupid integer);
            INSERT INTO pg_dist_local_group VALUES (3);
            CREATE TABLE partdist.shard_identity(local_oid oid,global_shard_id bigint);
            INSERT INTO partdist.shard_identity VALUES (7000,102009);
            CREATE TABLE partdist.dtx_participant(gid text, dtxid bigint, coord_gsid bigint, gsids bigint[]);
            CREATE TABLE records(gxid bigint);
            CREATE TABLE business(v integer);
            CREATE FUNCTION partdist.get_partition_flush_lsn(oid) RETURNS bigint LANGUAGE sql
                AS 'SELECT count(*) FROM records';
            CREATE FUNCTION partdist.partwal_read_record(oid,bigint)
                RETURNS TABLE(flags int,info int,gxid bigint,data bytea) LANGUAGE sql
                AS 'SELECT 2,0,r.gxid,NULL::bytea FROM records r WHERE $2=1';
        """ + body)
        classify = "SELECT coalesce(partdist.pg_raft_check_fastpath_divergence(7000::oid)::text,'pending');"
        for gid, final in [("shardpg_fc_99_102008_2", "COMMIT"),
                           ("shardpg_fc_99_102008_3", "ROLLBACK"),
                           ("citus_0_99_2_0", "ROLLBACK")]:
            xid = int(sql(f"BEGIN; INSERT INTO business VALUES (1); SELECT pg_current_xact_id(); PREPARE TRANSACTION '{gid}';"))
            sql(f"TRUNCATE records,partdist.dtx_participant; INSERT INTO records VALUES ((3::bigint<<48)|{xid & 0xffffffff});")
            assert sql(classify) == "1", gid
            for coord, shards, expected in [(102008, "{102008}", "1"),
                                             (102007, "{102009}", "1"),
                                             (102008, "{102009}", "pending" if gid.startswith("shardpg_fc_") else "1")]:
                sql(f"TRUNCATE partdist.dtx_participant; INSERT INTO partdist.dtx_participant VALUES ('{gid}',99,{coord},'{shards}');")
                assert sql(classify) == expected, (gid, coord, shards)
            sql(f"{final} PREPARED '{gid}';")
            assert sql(classify) == ("0" if final == "COMMIT" else "1"), (gid, final)
        assert sql("SELECT count(*) FROM pg_prepared_xacts;") == "0"
        assert sql("SELECT sum(v) FROM business;") == "1"
        print("PASS native and legacy prepared, wrong origin or shard, missing registration, commit and abort")
    finally:
        subprocess.run(ctl + ["-m", "immediate", "stop"], check=True, stdout=subprocess.DEVNULL)
