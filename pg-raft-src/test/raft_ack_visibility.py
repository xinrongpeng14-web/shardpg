#!/usr/bin/env python3
"""Real MVCC/rollback/prepared-prefix cases; disposable fixture only.

These test synthetic entries through AppendEntries, not PARWAL application,
leader self-vote durability, identity recovery, or membership changes.
"""
import os
import pathlib
import psycopg2

root = pathlib.Path('/work/fault-test')
marker = root / 'DISPOSABLE-RAFT-FIXTURE'
if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or
        not pathlib.Path('/.dockerenv').exists() or
        os.uname().nodename != os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') or
        not marker.is_file() or marker.is_symlink() or
        marker.read_text().strip() != 'SHARDPG DISPOSABLE FAULT TEST ONLY' or
        (root / 'active').exists()):
    raise SystemExit('Refusing: dedicated disposable fixture required.')

base_arg = os.environ.get('ACK_TEST_BASE', '1952700')
if not base_arg.isascii() or not base_arg.isdecimal() or not 1 <= int(base_arg) <= 9999999999000:
    raise SystemExit('Invalid fresh ACK_TEST_BASE.')
base = int(base_arg)

kwargs = dict(host='127.0.0.1', port=18533, user='postgres',
              dbname='postgres', connect_timeout=5)
a = psycopg2.connect(**kwargs)
b = psycopg2.connect(**kwargs)
b.autocommit = True

def sql(conn, text, args=()):
    with conn.cursor() as c:
        c.execute(text, args)
        return c.fetchone()[0] if c.description else None

for conn in (a, b):
    sql(conn, 'SET statement_timeout=5000')
a.commit()

def fresh(gid):
    assert sql(b, 'SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=%s', (gid,)) == 0
    assert not (root / 'node2' / f'pg_raft_hardstate.{gid}').exists()
    assert sql(b, 'SELECT partdist.pg_raft_group_create_internal(%s,ARRAY[2,3])', (gid,))
    sql(b, 'SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=%s', (gid,))

def append(conn, gid, index):
    return sql(conn, "SELECT partdist.pg_raft_append_entries(100,3,%s,%s,0,%s,100,'OP_NODE_STATUS','{}',%s,NULL)",
               (index-1, 100 if index>1 else 0, index, gid))

def heartbeat(conn, gid, index):
    return sql(conn, 'SELECT partdist.pg_raft_append_entries(100,3,%s,100,0,NULL,NULL,NULL,NULL,%s,NULL)', (index, gid))

try:
    gid = base + 0
    fresh(gid)
    assert append(a, gid, 1) == '100 1'
    assert heartbeat(b, gid, 1) == '100 0'
    assert append(b, gid, 2) == '100 0'
    assert heartbeat(a, gid, 1) == '100 0'
    assert append(a, gid, 2) == '100 1', 'own append batch must remain usable'
    assert heartbeat(b, gid, 2) == '100 0'
    a.commit()
    assert heartbeat(b, gid, 2) == '100 1'
    print('PASS: uncommitted prefixes rejected across connections; own append batch accepted only after COMMIT by other connection.', flush=True)

    gid = base + 1
    fresh(gid)
    assert append(a, gid, 1) == '100 1'
    sql(a, f"PREPARE TRANSACTION 'raft-visibility-{gid}'")
    a.rollback()  # Reset psycopg state after raw PREPARE; the prepared xact remains.
    assert sql(b, 'SELECT count(*) FROM partdist.raft_log WHERE group_id=%s', (gid,)) == 0
    assert heartbeat(b, gid, 1) == '100 0'
    sql(b, f"ROLLBACK PREPARED 'raft-visibility-{gid}'")
    assert heartbeat(b, gid, 1) == '100 0'
    print('PASS: prepared and rolled-back prefixes rejected.', flush=True)

    gid = base + 2
    fresh(gid)
    assert append(a, gid, 1) == '100 1'
    sql(a, f"PREPARE TRANSACTION 'raft-visibility-{gid}'")
    a.rollback()
    assert sql(b, 'SELECT count(*) FROM partdist.raft_log WHERE group_id=%s', (gid,)) == 0
    assert heartbeat(b, gid, 1) == '100 0'
    sql(b, f"COMMIT PREPARED 'raft-visibility-{gid}'")
    assert heartbeat(b, gid, 1) == '100 1'
    print('PASS: prefix accepted after COMMIT PREPARED.', flush=True)

    gid = base + 3
    fresh(gid)
    sql(a, 'SET LOCAL synchronous_commit=off')
    assert append(a, gid, 1) == '100 1'
    a.commit()
    wal = sql(b, 'SELECT pg_current_wal_insert_lsn()::text')
    assert heartbeat(b, gid, 1) == '100 1'
    assert sql(b, 'SELECT pg_current_wal_flush_lsn() >= %s::pg_lsn', (wal,))
    print('PASS: heartbeat success after async SQL commit has flushed through observed WAL position.', flush=True)

    gid = base + 4
    fresh(gid)
    sql(b, f"CREATE FUNCTION partdist.test_skip_raft_row() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN IF NEW.group_id={gid} THEN RETURN NULL; END IF; RETURN NEW; END$$")
    sql(b, 'CREATE TRIGGER test_skip_raft_row BEFORE INSERT ON partdist.raft_log FOR EACH ROW EXECUTE FUNCTION partdist.test_skip_raft_row()')
    try:
        try:
            append(b, gid, 1)
            raise AssertionError('zero-row write silently succeeded')
        except psycopg2.Error as e:
            assert 'did not insert or update one row' in str(e), str(e)
        assert heartbeat(b, gid, 1) == '100 0'
    finally:
        sql(b, 'DROP TRIGGER test_skip_raft_row ON partdist.raft_log')
        sql(b, 'DROP FUNCTION partdist.test_skip_raft_row()')
    print('PASS: zero-row SQL write raises a concrete failure and cannot be confirmed by a later heartbeat.', flush=True)
finally:
    a.rollback()
    a.close()
    for gid in (base + 1, base + 2):
        if sql(b, 'SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s', (f'raft-visibility-{gid}',)):
            sql(b, f"ROLLBACK PREPARED 'raft-visibility-{gid}'")
    b.close()
