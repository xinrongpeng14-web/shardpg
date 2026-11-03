#!/usr/bin/env python3
"""Two real private PostgreSQL voters, in the existing disposable container."""
import os, re, subprocess, time
from pathlib import Path
import psycopg2

assert os.environ.get('RAFT_STRICT_FIXTURE') == '1'
base = Path('/work/rni-private-pair')
pgbin = Path('/work/peerhello-pg/bin')
assert not base.exists(), 'never overwrite an existing fixture'
base.mkdir()
uuid = '66666666-6666-4666-8666-666666666666'
inc = {5: '55555555-0000-4000-8000-000000000005',
       6: '66666666-0000-4000-8000-000000000006'}
sid = {}
started = []
def run(*args):
    return subprocess.run([str(x) for x in args], check=True, timeout=120,
                          text=True, stdout=subprocess.PIPE).stdout
def ctl(node, action):
    data = base/('node%d' % node)
    extra = ['-m', 'fast', '-w', 'stop'] if action == 'stop' else ['-l', base/('node%d.log' % node), '-w', 'start']
    run(pgbin/'pg_ctl', '-D', data, *extra)
def connect(node):
    c = psycopg2.connect('host=%s port=%d user=postgres dbname=postgres' % (base/'socket', 18986+node))
    c.autocommit = True
    return c
(base/'socket').mkdir()
for node in (5, 6):
    data = base/('node%d' % node)
    run(pgbin/'pg_raft_initdb', '--pg-bin', pgbin, '--node-id', node,
        '--cluster-uuid', uuid, '--bootstrap-voters', '5,6', '-D', data,
        '--', '--no-locale', '-A', 'trust')
    info = run(pgbin/'pg_controldata', data)
    sid[node] = re.search(r'Database system identifier:\s*(\d+)', info).group(1)
    with (data/'postgresql.conf').open('a') as f:
        f.write("""
listen_addresses = '127.0.0.1'
port = %d
unix_socket_directories = '%s'
shared_preload_libraries = 'citus,pg_partdist,pg_raft'
shared_buffers = '64MB'
max_connections = 30
max_worker_processes = 16
max_prepared_transactions = 50
pg_raft.node_id = %d
pg_raft.raft_enabled = on
pg_raft.peers = '5@127.0.0.1:18991,6@127.0.0.1:18992'
pg_raft.coordinator_node_id = 5
pg_raft.election_timeout_ms = 1500
pg_partdist.tso_master = on
citus.recover_2pc_interval = -1
""" % (18986+node, base/'socket', node))
bundle = base/'bundle'
bundle.mkdir()
run(pgbin/'pg_raft_node_genesis', 'create', bundle, uuid,
    ','.join('%d:%s:%s' % (n, sid[n], inc[n]) for n in (5, 6)))
for node in (5, 6):
    run(pgbin/'pg_raft_node_genesis', 'install', base/('node%d' % node),
        bundle, node, sid[node], inc[node])
try:
    for node in (5, 6):
        ctl(node, 'start'); started.append(node)
        c = connect(node); cur = c.cursor()
        for ext in ('citus', 'pg_partdist', 'pg_raft'):
            cur.execute('CREATE EXTENSION ' + ext)
        c.close()
    cert = (bundle/'pg_raft_node_genesis').read_bytes()
    c = connect(6); cur = c.cursor()
    cur.execute("SELECT partdist.pg_raft_peer_hello_v2(decode(%s,'hex'), ARRAY[5,6], 5, 6, %s, %s, decode(%s,'hex'))",
                (uuid.replace('-',''), psycopg2.Binary(cert), sid[5], inc[5].replace('-','')))
    assert cur.fetchone()[0] == '6:%s:%s' % (sid[6], inc[6])
    cur.execute("SELECT partdist.pg_raft_peer_hello_v2(decode(%s,'hex'), ARRAY[5,6], 5, 6, %s, %s, decode(%s,'hex'))",
                (uuid.replace('-',''), psycopg2.Binary(cert), sid[6], inc[5].replace('-','')))
    assert cur.fetchone()[0] is None
    cur.execute("SELECT partdist.pg_raft_peer_hello(decode(%s,'hex'), ARRAY[5,6], 5, 6)",
                (uuid.replace('-',''),))
    assert cur.fetchone()[0] is False
    c.close()
    for _ in range(80):
        roles=[]
        for node in (5, 6):
            c=connect(node); cur=c.cursor()
            cur.execute('SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=0')
            roles.append(cur.fetchone()[0]); c.close()
        if roles.count('leader') == 1 and roles.count('follower') == 1:
            break
        time.sleep(.25)
    assert roles.count('leader') == 1 and roles.count('follower') == 1, roles
    print('two voters accepted exact identities, rejected mismatched and legacy hello, elected one leader')
finally:
    for node in reversed(started):
        ctl(node, 'stop')
