#!/usr/bin/env python3
"""Exercise the production OP_NODE_STATUS SQL against an isolated PostgreSQL.

This tests the SQL text embedded in raft_apply.c, including a concurrent
DELETE, but not identity/retirement fencing, Raft replication or C/SPI itself.
The caller must create the dedicated disposable server for this exact test.
"""
import ast
import json
import os
import pathlib
import re
import threading
import time

import psycopg2

root = pathlib.Path(__file__).resolve().parents[1]
source = (root / 'src/raft_apply.c').read_text()
start = source.index('else if (strcmp(op_type, PG_RAFT_OP_NODE_STATUS) == 0)')
end = source.index('else if (strcmp(op_type, PG_RAFT_OP_PARTITION_SECONDARIES) == 0)', start)
block = source[start:end]
match = re.search(r'appendStringInfo\(&sql,\s*(.*?)\s*,\s*quote_literal_cstr\(payload_json\)\);', block, re.S)
assert match, 'production SQL has changed: review the extraction'
tokens = re.findall(r'"(?:\\.|[^"\\])*"', match.group(1))
assert ''.join(re.sub(r'\s+', '', t) for t in tokens) == re.sub(r'\s+', '', match.group(1))
sql = ''.join(ast.literal_eval(token) for token in tokens)
assert sql.count('%s') == 1

dsn = os.environ['SHARDPG_NODE_STATUS_TEST_DSN']
conn = psycopg2.connect(dsn)
conn.autocommit = True
with conn.cursor() as cur:
    cur.execute("SELECT current_database(),current_setting('data_directory'),inet_server_addr()")
    database, data, address = cur.fetchone()
    assert database == 'node_status_component' and address is None
    assert data == '/work/scale-e2e-v8/node-status-test-r523/pgdata'
    cur.execute('CREATE SCHEMA partdist')
    cur.execute('CREATE TABLE partdist.node_map (node_id integer PRIMARY KEY, '
                'hostname text NOT NULL, port integer NOT NULL, status text NOT NULL, '
                'last_heartbeat timestamptz, display_name text)')


def apply(cur, value):
    cur.execute(sql, (json.dumps(value),))


def row(cur, node):
    cur.execute('SELECT node_id,hostname,port,status,display_name FROM partdist.node_map WHERE node_id=%s', (node,))
    return cur.fetchone()


with conn.cursor() as cur:
    for payload in ({'node_id': 65, 'status': 'active'},
                    {'node_id': 65, 'status': 'down', 'hostname': 'real-host'},
                    {'node_id': 65, 'status': 'active', 'port': 18765},
                    {'node_id': 65, 'status': 'active', 'hostname': None, 'port': 18765},
                    {'node_id': 65, 'status': 'active', 'hostname': 'real-host', 'port': None}):
        apply(cur, payload)
        assert row(cur, 65) is None, payload
    # A complete address still permits the existing registration behavior.
    apply(cur, {'node_id': 65, 'status': 'active', 'hostname': 'real-host', 'port': 18765,
                'display_name': 'edge65'})
    assert row(cur, 65) == (65, 'real-host', 18765, 'active', 'edge65')
    # A liveness update preserves the known endpoint and display name.
    apply(cur, {'node_id': 65, 'status': 'down'})
    assert row(cur, 65) == (65, 'real-host', 18765, 'down', 'edge65')
    # Existing explicit partial-field semantics remain supported.
    apply(cur, {'node_id': 65, 'status': 'active', 'hostname': 'new-host'})
    assert row(cur, 65) == (65, 'new-host', 18765, 'active', 'edge65')
    apply(cur, {'node_id': 65, 'status': 'active', 'hostname': 'final-host', 'port': 18766})
    assert row(cur, 65) == (65, 'final-host', 18766, 'active', 'edge65')
    apply(cur, {'node_id': 65, 'status': 'active', 'display_name': None})
    assert row(cur, 65) == (65, 'final-host', 18766, 'active', None)

# An UPDATE cannot turn a concurrently deleted row into a placeholder insert.
deleting = psycopg2.connect(dsn)
updating = psycopg2.connect(dsn)
with updating.cursor() as cur:
    cur.execute('SELECT pg_backend_pid()')
    updater_pid = cur.fetchone()[0]
with deleting.cursor() as cur:
    cur.execute('DELETE FROM partdist.node_map WHERE node_id=65')
started = threading.Event()
errors = []


def update_while_deleted():
    try:
        with updating.cursor() as cur:
            started.set()
            apply(cur, {'node_id': 65, 'status': 'active'})
        updating.commit()
    except BaseException as exc:
        errors.append(repr(exc))


worker = threading.Thread(target=update_while_deleted)
worker.start()
assert started.wait(5)
blocked = False
with conn.cursor() as cur:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        cur.execute('SELECT cardinality(pg_blocking_pids(%s)) > 0', (updater_pid,))
        if cur.fetchone()[0]:
            blocked = True
            break
        time.sleep(.1)
assert blocked, 'the test did not reach the intended concurrent-delete wait'
deleting.commit()
worker.join(10)
assert not worker.is_alive() and not errors, errors
with conn.cursor() as cur:
    assert row(cur, 65) is None, 'status replay resurrected a concurrently deleted row'
deleting.close()
updating.close()
conn.close()
print('PASS OP_NODE_STATUS missing/partial address, existing row, explicit registration and concurrent deletion')
