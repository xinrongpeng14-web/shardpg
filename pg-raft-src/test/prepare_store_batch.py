"""Run once in a disposable database with a local RF1 leader and prepare_log_batch=on.

Use the same PGHOST/PGPORT/PGDATABASE/PGUSER as psql. The fixture registers
three local heaps, observes the real autonomous storage INSERT, then forces
one such INSERT to fail. It leaves its evidence in schema prepare_store_test.
"""
import os
import subprocess
import time


GROUPS = (710041, 710042, 710043)
BASE = "prepare_store_test"
PSQL = ["psql", "-XqAt", "-v", "ON_ERROR_STOP=1"]


def conn(sql, name="prepare_fixture"):
    return subprocess.Popen(PSQL + ["-c", sql], text=True, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, env={**os.environ, "PGAPPNAME": name})


def result(p, success=True):
    out, err = p.communicate(timeout=20)
    if (p.returncode == 0) != success:
        raise RuntimeError(f"psql returned {p.returncode}: {err}")
    return out.strip() if success else err


def query(sql):
    return result(conn(sql))


def until(sql, seconds=10):
    deadline = time.monotonic() + seconds
    while query(sql) != "t":
        if time.monotonic() >= deadline:
            raise RuntimeError(f"condition timed out: {sql}")
        time.sleep(.02)


def setup():
    for setting in ("fsync", "full_page_writes", "synchronous_commit", "pg_raft.prepare_log_batch"):
        assert query(f"SHOW {setting}") == "on", setting
    for setting in ("pg_partdist.single_replica_fast_commit", "pg_raft.single_member_fast_commit"):
        assert query(f"SHOW {setting}") == "off", setting
    node = int(query("SHOW pg_raft.node_id"))
    query(f"CREATE SCHEMA {BASE}")
    for group in GROUPS:
        table = f"{BASE}.heap_{group}"
        query(f"CREATE TABLE {table}(v int NOT NULL)")
        query(f"INSERT INTO {table} VALUES (0)")
        query(f"SELECT partdist.init_partition_wal('{table}'::regclass)")
        query(f"""INSERT INTO partdist.shard_identity(global_shard_id,local_oid,relfilenode,local_relname)
                  SELECT {group},oid,relfilenode,relname FROM pg_class WHERE oid='{table}'::regclass""")
        assert query(f"SELECT partdist.pg_raft_group_create({group}, ARRAY[{node}])") == "t"
        query(f"SELECT partdist.pg_raft_group_campaign({group})")
    until(f"""SELECT count(*)=3 FROM partdist.pg_raft_group_status()
              WHERE group_id BETWEEN {GROUPS[0]} AND {GROUPS[-1]} AND lower(state)='leader'""", 30)
    query(f"""CREATE TABLE {BASE}.gate(mode text);
              CREATE TABLE {BASE}.audit(groups bigint[], staged boolean);
              CREATE FUNCTION {BASE}.watch() RETURNS trigger LANGUAGE plpgsql AS $$
              DECLARE gs bigint[]; staged boolean; m text;
              BEGIN
                -- Recovery can insert a missing ring row before PREPARE queues
                -- its next proposal. Only hold the candidate's own statement.
                IF NOT starts_with(current_query(), 'INSERT INTO partdist.raft_log ') OR
                   position(' WHERE (partdist.raft_log.term = EXCLUDED.term' in current_query()) = 0
                   THEN RETURN NULL; END IF;
                SELECT array_agg(DISTINCT group_id), bool_and(NOT committed) INTO gs, staged
                  FROM new_rows WHERE group_id BETWEEN {GROUPS[0]} AND {GROUPS[-1]};
                IF gs IS NULL OR NOT staged THEN RETURN NULL; END IF;
                INSERT INTO {BASE}.audit VALUES(gs, staged);
                SELECT mode INTO m FROM {BASE}.gate;
                IF m IS NOT NULL THEN
                  WHILE NOT pg_try_advisory_xact_lock_shared(6710041) LOOP
                    PERFORM pg_sleep(0.01);
                  END LOOP;
                  IF m='reject' AND cardinality(gs)>1 THEN
                    RAISE EXCEPTION 'fixture rejected combined log append';
                  END IF;
                END IF;
                RETURN NULL;
              END $$;
              CREATE TRIGGER observe_prepare_store AFTER INSERT ON partdist.raft_log
              REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION {BASE}.watch()""")


def run(group, tag):
    return conn(f"BEGIN; UPDATE {BASE}.heap_{group} SET v=v+1; PREPARE TRANSACTION '{tag}_{group}'",
                name=f"prepare_client_{group}")


def values():
    return [int(query(f"SELECT v FROM {BASE}.heap_{g}")) for g in GROUPS]


def gated_round(tag, mode, initial):
    reject = mode != "open"
    query(f"TRUNCATE {BASE}.gate, {BASE}.audit")
    query(f"INSERT INTO {BASE}.gate VALUES ('{mode}')")
    gate = conn("BEGIN; SELECT pg_advisory_xact_lock(6710041); SELECT pg_sleep(30)", "prepare_gate")
    clients = []
    try:
        until("SELECT EXISTS(SELECT FROM pg_stat_activity WHERE application_name='prepare_gate' AND wait_event='PgSleep')")
        clients.append(run(GROUPS[0], tag))
        until("SELECT EXISTS(SELECT FROM pg_stat_activity WHERE application_name='shardpg_raft_store' AND wait_event='PgSleep')")
        clients.extend(run(g, tag) for g in GROUPS[1:])
        until("""SELECT count(*)>=2 FROM pg_stat_activity WHERE application_name LIKE 'prepare_client_%'
                 AND wait_event_type='LWLock' AND wait_event='pg_raft_prepare_store'""", 3)
        # Allow an independent heartbeat while the local write has no ACK.
        time.sleep(int(query("SELECT current_setting('pg_raft.heartbeat_ms')::int")) / 1000 + .1)
        assert query(f"""SELECT count(*)=3 AND bool_and(commit_index < last_log_index)
                         FROM partdist.pg_raft_group_status()
                         WHERE group_id BETWEEN {GROUPS[0]} AND {GROUPS[-1]}""") == "t"
        assert all(p.poll() is None for p in clients)
        assert values() == initial
        assert query(f"SELECT count(*) FROM pg_prepared_xacts WHERE gid LIKE '{tag}_%'") == "0"
    finally:
        query("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='prepare_gate'")
        gate.communicate(timeout=5)
    for i, p in enumerate(clients):
        err = result(p, success=not reject or i == 0)
        if reject and i > 0:
            assert "PREPARE log batch failed" in err or "autonomous log write failed" in err, err
    query(f"TRUNCATE {BASE}.gate")
    if reject:
        query(f"ROLLBACK PREPARED '{tag}_{GROUPS[0]}'")
        assert values() == initial
        combined = query(f"SELECT count(*) FROM {BASE}.audit WHERE cardinality(groups)>1")
        assert combined == ("1" if mode == "lost" else "0"), combined
    else:
        assert query(f"SELECT count(*) FROM {BASE}.audit WHERE groups=ARRAY[{GROUPS[1]},{GROUPS[2]}]::bigint[] AND staged") == "1"
        assert values() == [0, 0, 0]
        for i, group in enumerate(GROUPS):
            finish = "COMMIT" if i < 2 else "ROLLBACK"
            query(f"{finish} PREPARED '{tag}_{group}'")
        assert values() == [1, 1, 0]


if __name__ == "__main__":
    setup()
    gated_round("combine_ok", "open", [0, 0, 0])
    gated_round("combine_fail", "reject", [1, 1, 0])
    marker = os.environ.get("SHARDPG_TEST_DROP_STORE_ACK")
    if marker:
        with open(marker, "x"):
            pass
        gated_round("combine_lost", "lost", [1, 1, 0])
        assert not os.path.exists(marker), "injection did not run"
    for gid in GROUPS:
        result(run(gid, "after_error"))
        query(f"COMMIT PREPARED 'after_error_{gid}'")
    assert values() == [2, 2, 1]
    assert query("SELECT count(*) FROM pg_prepared_xacts WHERE gid LIKE 'combine_%' OR gid LIKE 'after_error_%'") == "0"
    for gid in GROUPS:
        assert query(f"""SELECT count(*) > 0 AND bool_and(r.orig_lsn IS NOT NULL AND
                         (l.payload->>'gxid')::bigint=r.gxid
                         AND (l.payload->>'nbytes')::int=length(r.data)
                         AND (l.payload->>'orig_lsn')::pg_lsn=r.orig_lsn
                         AND (l.payload->>'rmid')::int=r.rmid AND (l.payload->>'info')::int=r.info
                         AND (l.payload->>'flags')::int=r.flags)
                     FROM partdist.raft_log l CROSS JOIN LATERAL partdist.partwal_read_record(
                         '{BASE}.heap_{gid}'::regclass,(l.payload->>'partition_lsn')::bigint) r
                     WHERE group_id={gid} AND op_type='OP_PARWAL' AND committed""") == "t"
    print("PASS: concurrent local groups shared one staged INSERT, independent PREPARE/finish, failed batch rolled back, subsequent commits succeeded")
