#!/usr/bin/env python3
"""Crash the test's own postmaster while a replayed freeze waits for pg_class."""
import argparse
import concurrent.futures
import contextlib
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile
import time

import psycopg2


def run(pg_bin, work):
    work.mkdir()  # Require a new directory. Retain it for offline inspection.
    pgdata = work / "data"
    evidence = {}

    def record(label, **fields):
        evidence[label] = fields
        (work / "evidence.json").write_text(json.dumps(evidence, indent=2) + "\n")

    def pg(command, *args):
        subprocess.run([pg_bin / command, *map(str, args)], check=True, timeout=75)

    with tempfile.TemporaryDirectory(prefix="freeze-replay-") as sock:
        port = 25316

        def connection(name="observer"):
            return psycopg2.connect(host=sock, port=port, user="postgres", database="postgres",
                                    application_name=name, connect_timeout=5, options="-c statement_timeout=20000")

        def query(sql, args=None, name="observer"):
            with contextlib.closing(connection(name)) as db:
                db.autocommit = True
                with db.cursor() as cur:
                    cur.execute(sql, args)
                    return cur.fetchall() if cur.description else []

        def start(label):
            pg("pg_ctl", "-D", pgdata, "-l", work / (label + ".log"), "-w", "start")
            assert query("SHOW data_directory") == [(str(pgdata),)]

        def checkpoint():
            blob = (directory / "apply_checkpoint").read_bytes()
            magic, version, local_oid, plsn = struct.unpack_from("<III4xQ", blob)
            assert (magic, version, local_oid) == (0x4143484B, 3, oid)
            return plsn

        def catch_up(target, name="observer"):
            return query("SELECT partdist.replay_catchup('freeze_fixture'::regclass,%s,15000)",
                         (target,), name)

        pg("initdb", "-D", pgdata, "-U", "postgres", "-A", "trust", "--no-locale",
           "--encoding=UTF8")
        with (pgdata / "postgresql.conf").open("a") as conf:
            conf.write(f"""
listen_addresses=''
port={port}
unix_socket_directories='{sock}'
shared_preload_libraries='citus,pg_partdist'
fsync=on
full_page_writes=on
max_worker_processes=40
max_prepared_transactions=32
pg_partdist.replay_naptime_ms=20
""")
        try:
            start("initial")
            query("CREATE EXTENSION citus")
            query("SET citus.enable_ddl_propagation=off; CREATE EXTENSION pg_partdist")
            query("CREATE TABLE freeze_fixture(k integer)")
            oid, locator, database, frozen, multi = query("""
                SELECT c.oid::int,c.relfilenode::int,d.oid::int,c.relfrozenxid::text,c.relminmxid::text
                FROM pg_class c,pg_database d
                WHERE c.oid='freeze_fixture'::regclass AND d.datname=current_database()
            """)[0]
            old_frozen, multi = int(frozen), int(multi)
            expected = int(query("SELECT pg_current_xact_id()::text")[0][0])
            assert 3 < old_frozen < expected < 2**32
            query("""SELECT partdist.replay_set_locmap('freeze_fixture'::regclass,array[0],array[0],
                      array[1663]::oid[],array[%s]::oid[],array[%s]::oid[])""", (database, locator))
            directory = pgdata / "pg_parwal" / str(oid)
            header = struct.Struct("<IIQQBBBBIQ")

            def wal_record(plsn, rmid, opcode, category, payload):
                return header.pack(0x50415254, oid, 0, plsn, rmid, opcode, 3, category,
                                   len(payload), 0) + payload

            # The empty heap can advance to this already committed XID. The first
            # DTX record only establishes a durable position before FREEZE_UPDATE.
            freeze = struct.pack("<IIBBHII", 1, 0, 0, 0, 0, expected, multi)
            stream = wal_record(1, 0, 5, 8, b"x") + wal_record(2, 255, 2, 4, freeze)
            for name, contents in [("checkpoint", struct.pack("<IIQQ", 0x43484B50, locator, 0, 2)),
                                   ("000000010000000000000001", stream)]:
                with (directory / name).open("wb") as f:
                    f.write(contents)
                    f.flush()
                    os.fsync(f.fileno())
            query("SELECT partdist.replay_enable('freeze_fixture'::regclass)")
            assert catch_up(1) == [(1,)] and checkpoint() == 1
            record("before", checkpoint=1, frozen=old_frozen, expected=expected)

            with (concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool,
                  contextlib.closing(connection("freeze-blocker")) as blocker):
                with blocker.cursor() as cur:
                    cur.execute("LOCK TABLE pg_catalog.pg_class IN SHARE MODE")
                request = pool.submit(catch_up, 2, "freeze-consumer")
                until = time.monotonic() + 10
                while time.monotonic() < until:
                    waiting = query("""SELECT wait_event_type,wait_event FROM pg_stat_activity
                        WHERE application_name='freeze-consumer' AND state='active'""")
                    if waiting == [("Lock", "relation")]:
                        break
                    if request.done():
                        request.result()
                        raise AssertionError("freeze returned while its catalog update was blocked")
                    time.sleep(.01)
                else:
                    blocker.rollback()
                    raise TimeoutError("catalog update did not reach the held lock")

                record("blocked", checkpoint=checkpoint(), wait=waiting)
                pg("pg_ctl", "-D", pgdata, "-m", "immediate", "-w", "stop")
                try:
                    request.result(timeout=10)
                except psycopg2.Error:
                    pass
                else:
                    raise AssertionError("the interrupted request reported success")

            marker = directory / "replay_inflight"
            record("stopped", checkpoint=checkpoint(), inflight=marker.is_file())
            assert checkpoint() == 1 and marker.is_file()
            start("restarted")
            assert catch_up(2) == [(2,)]
            fields = query("""SELECT relfrozenxid::text,relminmxid::text
                              FROM pg_class WHERE oid='freeze_fixture'::regclass""")[0]
            record("recovered", checkpoint=checkpoint(), frozen=fields[0], multi=fields[1],
                   inflight=marker.is_file())
            assert tuple(map(int, fields)) == (expected, multi)
            assert checkpoint() == 2 and not marker.exists()
        finally:
            if (pgdata / "postmaster.pid").exists():
                pg("pg_ctl", "-D", pgdata, "-m", "fast", "-w", "stop")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", required=True, type=Path)
    parser.add_argument("--work-dir", required=True, type=Path,
                        help="New directory for this disposable cluster and its evidence")
    args = parser.parse_args()
    run(args.pg_bin.resolve(), args.work_dir.resolve())
