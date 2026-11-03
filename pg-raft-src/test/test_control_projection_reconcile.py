#!/usr/bin/env python3
"""Exercise diagnostic projection recovery on a disposable single-voter PG.

Requires RAFT_ALLOCATION_DSN. The test writes diagnostic rows; never use it
against a production database.
"""
import os
import threading
import time

import psycopg2


def main():
    dsn = os.environ['RAFT_ALLOCATION_DSN']
    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    cur = conn.cursor()
    for _ in range(100):
        cur.execute('select state,last_log_index from partdist.pg_raft_group_status() where group_id=0')
        state, last = cur.fetchone()
        if state == 'leader' and last > 0:
            break
        time.sleep(.1)
    else:
        raise AssertionError('fixture must be a running single-voter leader')

    cur.execute('delete from partdist.raft_log where group_id=0 and log_index=1')
    cur.execute("insert into partdist.raft_log(group_id,log_index,term,op_type,payload,committed) "
                "select 0,%s+n,1,'OP_NOOP','{}'::jsonb,false from generate_series(1,70) n", (last,))
    for _ in range(200):
        cur.execute('select partdist.pg_raft_apply_committed()')
        cur.execute('select count(*) from partdist.raft_log where group_id=0 and log_index>%s', (last,))
        stale = cur.fetchone()[0]
        cur.execute('select count(*) from partdist.raft_log where group_id=0 and log_index=1')
        restored = cur.fetchone()[0]
        if stale == 0 and restored == 1:
            break
        time.sleep(.02)
    assert stale == 0 and restored == 1, (stale, restored)
    cur.execute('select last_log_index from partdist.pg_raft_group_status() where group_id=0')
    assert cur.fetchone()[0] == last, 'diagnostic repair must not change the journal'

    # Hold the stale row in another transaction: cleanup must time out and
    # release its session advisory lock, then succeed after the row unlocks.
    cur.execute("insert into partdist.raft_log(group_id,log_index,term,op_type,payload,committed) "
                "values (0,%s,1,'OP_NOOP','{}'::jsonb,false)", (last + 10000,))
    blocker = psycopg2.connect(dsn)
    locked = blocker.cursor()
    locked.execute('update partdist.raft_log set term=2 where group_id=0 and log_index=%s', (last + 10000,))
    assert locked.rowcount == 1
    result = []

    def reconcile():
        worker = psycopg2.connect(dsn)
        worker.autocommit = True
        w = worker.cursor()
        w.execute('select pg_backend_pid()')
        pid = w.fetchone()[0]
        started = time.monotonic()
        w.execute('select partdist.pg_raft_apply_committed()')
        assert w.fetchone()[0]
        elapsed = time.monotonic() - started
        w.execute("select count(*) from pg_locks where pid=%s and locktype='advisory' and granted", (pid,))
        result.append((elapsed, w.fetchone()[0]))
        worker.close()

    thread = threading.Thread(target=reconcile)
    thread.start()
    thread.join(5)
    assert not thread.is_alive(), 'projection row lock left maintenance stuck'
    assert result and .3 <= result[0][0] < 4 and result[0][1] == 0, result
    blocker.rollback()
    blocker.close()
    cur.execute('select partdist.pg_raft_apply_committed()')
    cur.execute('select count(*) from partdist.raft_log where group_id=0 and log_index=%s', (last + 10000,))
    assert cur.fetchone()[0] == 0, 'cleanup did not retry after lock release'
    conn.close()
    print('projection prefix/suffix repaired; row lock timeout releases transition lock and retries')


if __name__ == '__main__':
    main()
