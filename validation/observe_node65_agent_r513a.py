#!/usr/bin/env python3
"""One bounded observation of the already-running original node65 admission.

This script issues no management operation or membership change. The database
status functions are not necessarily physically read-only: normal recovery or
projection repair may be performed by those functions. The observation is a
non-atomic collection of independent node snapshots, not a consensus decision.
"""
import concurrent.futures
import json
import os
import pathlib
import socket
import time
import traceback

import psycopg2

ROOT = pathlib.Path('/work/scale-e2e-v8')
assert os.geteuid() != 0 and socket.gethostname() == '118ac2a4668c'
assert pathlib.Path('/.dockerenv').exists()
assert (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
original = json.loads((ROOT / 'evidence/admit-node65-r511/result.json').read_text())
assert original['request_started'] and original['operation_key'].startswith('add:')
OUT = ROOT / 'evidence/observe-node65-agent-r513a'
OUT.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'operation_key': original['operation_key'],
          'original_request_returned_at_start': original['request_returned'], 'nodes': {}}


def save():
    temp = OUT / 'result.tmp'
    temp.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    temp.replace(OUT / 'result.json')


def observe(node, port):
    entry = {'started': time.time()}
    try:
        conn = psycopg2.connect(host='127.0.0.1', port=port, user='postgres', dbname='postgres',
            passfile=str(ROOT / 'pgpass'), connect_timeout=5,
            options='-c statement_timeout=15000 -c lock_timeout=2000',
            application_name='r513a-one-time-membership-observation')
        try:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("SELECT current_setting('pg_raft.node_id')::integer,"
                    "current_setting('data_directory'),partdist.pg_raft_node_identity_status(),"
                    "partdist.pg_raft_membership_status(0),partdist.pg_raft_registered_node_identity(65)")
                nid, data, identity, membership, registered = cur.fetchone()
                assert nid == node and data == str(ROOT / f'node{node}'), (nid, data)
                entry.update({'node_identity': identity, 'membership': membership,
                              'registered_target': registered})
                cur.execute('SELECT state,current_term,leader_node_id,commit_index,last_applied '
                            'FROM partdist.pg_raft_group_status() WHERE group_id=0')
                entry['group_status'] = cur.fetchall()
        finally:
            conn.close()
    except Exception as exc:
        entry['error'] = repr(exc)
        entry['traceback'] = traceback.format_exc()
    entry['finished'] = time.time()
    return node, entry


save()
with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
    futures = [pool.submit(observe, n, p) for n, p in
               ((1, 18732), (2, 18733), (3, 18734), (47, 18747), (64, 18764), (65, 18765))]
    for future in concurrent.futures.as_completed(futures):
        node, entry = future.result()
        result['nodes'][str(node)] = entry
        save()
result['finished'] = time.time()
result['all_observed'] = len(result['nodes']) == 6 and all('error' not in n for n in result['nodes'].values())
save()
print(json.dumps({'evidence': str(OUT), 'all_observed': result['all_observed'],
                  'nodes': {n: {'error': v.get('error'), 'membership': v.get('membership'),
                                'group_status': v.get('group_status')}
                            for n, v in result['nodes'].items()}}, ensure_ascii=False))
