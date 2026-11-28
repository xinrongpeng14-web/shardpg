#!/usr/bin/env python3
"""Interleave ten-record batches on three shards sharing one physical replay worker."""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import re
import struct
import subprocess
import tempfile

import psycopg2


def run(pg_bin, work):
    work.mkdir()
    pgdata = work / "data"
    log = work / "postgres.log"
    history = 4096

    def pg(*arguments):
        subprocess.run([str(pg_bin / arguments[0]), *map(str, arguments[1:])],
                       check=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    def segment(path, oid, positions):
        # Native v3 DTX skip records exercise file locators without touching heap data.
        header = struct.Struct("<IIQQBBBBIQ")
        with path.open("wb") as output:
            for position in positions:
                output.write(header.pack(0x50415254, oid, 0, position, 0, 5, 3, 8, 1, 0))
                output.write(b"x")
            output.flush()
            os.fsync(output.fileno())

    with tempfile.TemporaryDirectory() as socket_dir:
        pg("initdb", "-D", pgdata, "-U", "postgres", "-A", "trust", "--no-locale", "--encoding=UTF8")
        with (pgdata / "postgresql.conf").open("a") as conf:
            conf.write(f"\nlisten_addresses=''\nunix_socket_directories='{socket_dir}'\n"
                       "shared_preload_libraries='citus,pg_partdist'\nmax_worker_processes=48\n"
                       "pg_partdist.replay_workers=1\npg_partdist.replay_naptime_ms=10\n"
                       "max_prepared_transactions=100\nlog_min_messages=debug1\n"
                       "fsync=on\nfull_page_writes=on\n")
        pg("pg_ctl", "-D", pgdata, "-l", log, "-w", "start")
        try:
            with closing(psycopg2.connect(host=socket_dir, user="postgres", dbname="postgres")) as conn:
                conn.autocommit = True
                with conn.cursor() as cur:
                    def catch(oid, bound):
                        start = log.stat().st_size
                        cur.execute("SELECT partdist.replay_catchup(%s::oid::regclass,%s,15000)", (oid, bound))
                        assert cur.fetchone() == (bound,)
                        with log.open("rb") as logfile:
                            logfile.seek(start)
                            lines = logfile.read().decode(errors="replace").splitlines()
                        scan = next(line for line in reversed(lines) if f"replay scan shard={oid} " in line and f"bound={bound} " in line)
                        return int(re.search(r"headers=(\d+)", scan)[1])

                    cur.execute("CREATE EXTENSION citus")
                    cur.execute("SET citus.enable_ddl_propagation=off")
                    cur.execute("CREATE EXTENSION pg_partdist")
                    shards = []
                    for i in range(3):
                        table = f"scan_handoff_{i}"
                        cur.execute(f"CREATE TABLE {table}(id integer)")
                        cur.execute("SELECT %s::regclass::oid, pg_relation_filenode(%s::regclass), oid "
                                    "FROM pg_database WHERE datname=current_database()", (table, table))
                        oid, filenode, dbid = cur.fetchone()
                        cur.execute("SELECT partdist.replay_set_locmap(%s::regclass, ARRAY[0], ARRAY[0], "
                                    "ARRAY[1663]::oid[], ARRAY[%s]::oid[], ARRAY[%s]::oid[])", (table, dbid, filenode))
                        directory = pgdata / "pg_parwal" / str(oid)
                        last = history + 40
                        (directory / "checkpoint").write_bytes(struct.pack("<IIQQ", 0x43484B50, filenode, 0, last))
                        segment(directory / "000000010000000000000001", oid, range(2, last + 1, 2))
                        segment(directory / "000000020000000000000001", oid, range(1, last + 1, 2))
                        cur.execute("SELECT partdist.replay_enable(%s::oid::regclass)", (oid,))
                        assert catch(oid, history) >= history
                        shards.append(oid)
                    counts = []
                    for iteration in (1, 2, 3):
                        for oid in shards:
                            count = catch(oid, history + 10 * iteration)
                            assert count < 512, (oid, count)
                            counts.append(count)
                    # The first shard is parked while its files change. A later
                    # PLSN witnesses the hole, so the old durable cursor must hold.
                    oid = shards[0]
                    directory = pgdata / "pg_parwal" / str(oid)
                    replacement = directory / "replacement"
                    missing = history + 31
                    segment(replacement, oid, (k for k in range(1, history + 41, 2) if k != missing))
                    replacement.replace(directory / "000000020000000000000001")
                    try:
                        catch(oid, history + 40)
                    except psycopg2.Error as exc:
                        assert "空洞" in str(exc) or "hole" in str(exc).lower(), exc
                    else:
                        raise AssertionError("replaced segment crossed a missing physical record")
                    cur.execute("SELECT durable FROM partdist.replay_status() WHERE shard=%s", (oid,))
                    durable, = cur.fetchone()
                    assert durable == missing - 1
                    (work / "evidence.json").write_text(json.dumps({"headers_after_handoff": counts,
                        "missing": missing, "durable": durable}, indent=2) + "\n")
        finally:
            pg("pg_ctl", "-D", pgdata, "-m", "fast", "-w", "stop")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", required=True, type=Path)
    parser.add_argument("--work-dir", required=True, type=Path, help="New directory for the disposable cluster")
    args = parser.parse_args()
    run(args.pg_bin.resolve(), args.work_dir.resolve())
