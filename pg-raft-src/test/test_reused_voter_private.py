#!/usr/bin/env python3
"""Negative test using only the dedicated disposable container's private paths.

The copied certificate is deliberately misused to simulate an operator giving
fresh PGDATA an existing voting node ID. This is not an authorized rejoin.
"""
import os
from pathlib import Path
import shutil
import subprocess
import time

import psycopg2

assert os.environ.get('RAFT_STRICT_FIXTURE') == '1'
base = Path('/work/rni-private-reuse')
data, socket = base / 'node', base / 'socket'
binary = Path('/work/peerhello-pg/bin')
bundle = Path('/work/rni-private-bundle-20261102')
assert not base.exists(), 'refusing to overwrite a pre-existing fixture'
base.mkdir()
socket.mkdir()
def run(*args):
    subprocess.run([str(x) for x in args], check=True, timeout=120,
                   stdout=subprocess.DEVNULL)
run(binary/'pg_raft_initdb', '--pg-bin', binary, '--node-id', '5',
    '--cluster-uuid', '55555555-5555-4555-8555-555555555555',
    '--bootstrap-voters', '5', '-D', data, '--', '--no-locale', '-A', 'trust')
for name in ('pg_raft_node_genesis', 'pg_raft_node_genesis.guard'):
    shutil.copyfile(bundle/name, data/name)
    os.chmod(data/name, 0o600)
with (data/'postgresql.conf').open('a') as conf:
    conf.write("""
listen_addresses = '127.0.0.1'
port = 18998
unix_socket_directories = '/work/rni-private-reuse/socket'
shared_preload_libraries = 'citus,pg_partdist,pg_raft'
shared_buffers = '64MB'
max_connections = 30
max_worker_processes = 16
max_prepared_transactions = 50
pg_raft.node_id = 5
pg_raft.raft_enabled = on
pg_raft.peers = '5@127.0.0.1:18998,6@127.0.0.1:18999'
pg_raft.coordinator_node_id = 5
pg_raft.election_timeout_ms = 1000
pg_partdist.tso_master = on
citus.recover_2pc_interval = -1
""")
run(binary/'pg_ctl', '-D', data, '-l', base/'server.log', '-w', 'start')
try:
    conn = psycopg2.connect('host=/work/rni-private-reuse/socket port=18998 user=postgres dbname=postgres')
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute('CREATE SCHEMA partdist')
    cur.execute("""CREATE FUNCTION partdist.pg_raft_group_status()
      RETURNS TABLE(group_id bigint, state text, current_term bigint,
        leader_node_id integer, last_log_index bigint, commit_index bigint,
        last_applied bigint, cluster_size integer, base_index bigint,
        base_term bigint) LANGUAGE C VOLATILE
        AS '$libdir/pg_raft', 'pg_raft_group_status'""")
    cur.execute("""CREATE FUNCTION partdist.pg_raft_group_propose(bigint,text,text)
      RETURNS bigint LANGUAGE C STRICT VOLATILE
      AS '$libdir/pg_raft', 'pg_raft_group_propose'""")
    for _ in range(10):
        cur.execute('SELECT state, leader_node_id FROM partdist.pg_raft_group_status() WHERE group_id=0')
        assert cur.fetchone() == ('identity_unavailable', 0)
        cur.execute("SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")
        assert cur.fetchone() == (0,)
        time.sleep(.25)
    conn.close()
finally:
    run(binary/'pg_ctl', '-D', data, '-m', 'fast', '-w', 'stop')
for name in ('pg_raft_hardstate', 'pg_raft_durable_log.0'):
    assert not (data/name).exists(), name + ' was unexpectedly created'
print('fresh reused voter ID denied status/proposal and never created control hardstate or journal')
