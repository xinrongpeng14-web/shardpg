"""Inspect local SQL projections on fixture nodes64/65 in read-only snapshots.

No Raft/status/recovery functions or management requests are called. The two
snapshots are non-atomic across nodes. SQL projections are not proof of the
complete independently durable Raft identity or membership state. Password
contents are neither read nor copied.
"""
import json
import os
import pathlib
import socket
import time
import traceback

import psycopg2

ROOT = pathlib.Path('/work/scale-e2e-v8')
OUT = ROOT / 'evidence/observe-retired51-refs-r527'
assert os.geteuid() != 0 and socket.gethostname() == '118ac2a4668c'
assert pathlib.Path('/.dockerenv').exists()
assert (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
OUT.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'nodes': {}, 'complete': False}


def save():
    temp = OUT / 'result.tmp'
    temp.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    temp.replace(OUT / 'result.json')


queries = (
    ('local', "SELECT current_setting('pg_raft.node_id')::int,current_setting('data_directory')"),
    ('node_map', "SELECT node_id,hostname,port,status,display_name FROM partdist.node_map "
                 "WHERE node_id=51 OR (hostname='node51' AND port=5432) "
                 "OR (hostname='127.0.0.1' AND port=18751) ORDER BY node_id"),
    ('identity_projection', 'SELECT to_jsonb(x) FROM partdist.raft_node_identity_current x WHERE node_id=51'),
    ('routes', 'SELECT partition_id::bigint,primary_node,secondary_nodes FROM partdist.partition_map '
               'WHERE primary_node=51 OR 51=ANY(secondary_nodes) ORDER BY partition_id'),
    ('citus_nodes', "SELECT nodename,nodeport,groupid,isactive,noderole::text FROM pg_dist_node "
                    "WHERE (nodename='node51' AND nodeport=5432) OR "
                    "(nodename='127.0.0.1' AND nodeport=18751) ORDER BY groupid"),
    ('citus_placements', "SELECT p.shardid,p.groupid,n.nodename,n.nodeport FROM pg_dist_placement p "
                         "JOIN pg_dist_node n ON n.groupid=p.groupid WHERE "
                         "(n.nodename='node51' AND n.nodeport=5432) OR "
                         "(n.nodename='127.0.0.1' AND n.nodeport=18751) "
                         "ORDER BY p.shardid,p.groupid"),
    ('raft_group_projection', 'SELECT group_id,members FROM partdist.raft_group '
                              'WHERE 51=ANY(members) ORDER BY group_id'),
    ('allocation_projection', "SELECT group_id,placement_node,state FROM partdist.raft_group_genesis "
                              "WHERE placement_node=51 ORDER BY group_id"),
)
try:
    save()
    for node, port in ((64, 18764), (65, 18765)):
        rows = {}
        result['nodes'][str(node)] = rows
        conn = psycopg2.connect(host='127.0.0.1', port=port, user='postgres', dbname='postgres',
                                passfile=str(ROOT / 'pgpass'), connect_timeout=10,
                                options='-c statement_timeout=30000 -c lock_timeout=3000',
                                application_name='r527-retired51-sql-observe')
        try:
            conn.set_session(isolation_level='REPEATABLE READ', readonly=True, autocommit=False)
            with conn.cursor() as cur:
                for label, sql in queries:
                    cur.execute(sql)
                    rows[label] = cur.fetchall()
            assert rows['local'] == [(node, str(ROOT / f'node{node}'))]
        finally:
            conn.rollback()
            conn.close()
        save()
    result['complete'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()

print(json.dumps({'complete': result['complete'], 'evidence': str(OUT)}))
