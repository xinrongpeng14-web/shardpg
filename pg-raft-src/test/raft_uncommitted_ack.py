#!/usr/bin/env python3
"""Probe follower acknowledgement across transactions on disposable node 2."""
import os
import pathlib
import subprocess
import sys

import psycopg2

root = pathlib.Path('/work/fault-test')
marker = root / 'DISPOSABLE-RAFT-FIXTURE'
if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or
        not pathlib.Path('/.dockerenv').exists() or
        not os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') or
        os.uname().nodename != os.environ['SHARDPG_TEST_CONTAINER_HOSTNAME'] or
        not marker.is_file() or marker.is_symlink() or
        marker.read_text().strip() != 'SHARDPG DISPOSABLE FAULT TEST ONLY' or
        (root / 'active').exists()):
    raise SystemExit('Refusing: dedicated disposable test container required.')

gid_arg = os.environ.get('FAULT_GROUP', '1952200')
if not gid_arg.isascii() or not gid_arg.isdecimal() or not 1 <= int(gid_arg) <= 9999999999999:
    raise SystemExit('Invalid fresh FAULT_GROUP.')
gid = int(gid_arg)
pgdata = root / 'node2'
for suffix in (f'pg_raft_hardstate.{gid}', f'pg_raft_seen.{gid}'):
    if (pgdata / suffix).exists():
        raise SystemExit('Refusing to reuse an existing group.')
pg_ctl = '/work/pg-install/bin/pg_ctl'
for node in (1, 2, 3):
    if subprocess.run([pg_ctl, '-D', str(root / f'node{node}'), 'status'],
                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
        raise SystemExit('Refusing: all fixture nodes must initially be stopped.')
cluster = '/source/pg-raft-src/test/fault_cluster.sh'
subprocess.run(['bash', cluster, 'start-node', '2'], check=True)
kwargs = dict(host='127.0.0.1', port=18533, user='postgres', dbname='postgres', connect_timeout=5)
admin = psycopg2.connect(**kwargs)
admin.autocommit = True
with admin.cursor() as c:
    c.execute('SET statement_timeout = 5000')
    c.execute('SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=%s', (gid,))
    if c.fetchone()[0] != 0:
        raise SystemExit('Refusing an existing runtime group.')
    c.execute('SELECT partdist.pg_raft_group_create_internal(%s, ARRAY[2,3])', (gid,))
    if not c.fetchone()[0]:
        raise SystemExit('Could not create test group.')
    c.execute('SELECT current_term, last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=%s', (gid,))
    term, last = c.fetchone()
    if last != 0:
        raise SystemExit(f'Unexpected existing group history: {last}')
term += 100
t1 = psycopg2.connect(**kwargs)
t2 = psycopg2.connect(**kwargs)
t2.autocommit = True
with t1.cursor() as c1, t2.cursor() as c2:
    c1.execute('SET LOCAL statement_timeout = 5000')
    c1.execute("SELECT partdist.pg_raft_append_entries(%s,3,0,0,0,1,%s,'OP_NODE_STATUS','{}',%s,NULL)", (term, term, gid))
    first = c1.fetchone()[0]
    print(f'T1 append response while transaction is open: {first}', flush=True)
    if first != f'{term} 1':
        raise SystemExit('NOT COVERED: could not establish the initial successful append.')
    c1.execute('SELECT count(*) FROM partdist.raft_log WHERE group_id=%s AND log_index=1', (gid,))
    own_row = c1.fetchone()[0]
    c2.execute('SET statement_timeout = 5000')
    c2.execute('SELECT count(*) FROM partdist.raft_log WHERE group_id=%s AND log_index=1', (gid,))
    visible_row = c2.fetchone()[0]
    print(f'Before T1 rollback: T1 sees row={own_row}, T2 sees row={visible_row}', flush=True)
    if (own_row, visible_row) != (1, 0):
        raise SystemExit('NOT COVERED: transaction isolation precondition did not hold.')
    c2.execute('SELECT partdist.pg_raft_append_entries(%s,3,1,%s,0,NULL,NULL,NULL,NULL,%s,NULL)', (term, term, gid))
    heartbeat = c2.fetchone()[0]
    print(f'T2 heartbeat prev=1 before T1 rollback: {heartbeat}', flush=True)
t1.rollback()
with admin.cursor() as c:
    c.execute('SELECT count(*) FROM partdist.raft_log WHERE group_id=%s AND log_index=1', (gid,))
    after_rollback = c.fetchone()[0]
print(f'Committed SQL rows after T1 rollback: {after_rollback}', flush=True)
t1.close()
t2.close()
admin.close()
subprocess.run(['bash', cluster, 'stop-node', '2'], check=True)
subprocess.run(['bash', cluster, 'start-node', '2'], check=True)
admin = psycopg2.connect(**kwargs)
admin.autocommit = True
with admin.cursor() as c:
    c.execute('SELECT count(*) FROM partdist.raft_log WHERE group_id=%s AND log_index=1', (gid,))
    after_restart = c.fetchone()[0]
admin.close()
print(f'Committed SQL rows after restart: {after_restart}', flush=True)
if after_rollback != 0 or after_restart != 0:
    raise SystemExit('NOT COVERED: rollback did not remove the SQL row.')
if heartbeat == f'{term} 1':
    print('KNOWN DEFECT: a separate transaction acknowledged an uncommitted predecessor that vanished after rollback and restart.', flush=True)
    sys.exit(1)
if heartbeat == f'{term} 0':
    print('PASS: a separate transaction refused the uncommitted predecessor.', flush=True)
    sys.exit(0)
raise SystemExit(f'NOT COVERED: unexpected heartbeat response {heartbeat!r}')
