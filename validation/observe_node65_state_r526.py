"""Observe the original node65 operation and six fixture nodes once.

No scaling, migration, manual metadata update, process control or retry is
issued. Status and DTX routines may perform normal recovery/repair and need not
be physically read-only. Password contents are neither read nor copied.
"""
import json
import os
import pathlib
import socket
import time
import traceback

import psycopg2

ROOT = pathlib.Path('/work/scale-e2e-v8')
OUT = ROOT / 'evidence/observe-node65-state-r526'
NODES = ((1, 18732), (2, 18733), (3, 18734), (47, 18747), (64, 18764), (65, 18765))
assert os.geteuid() != 0 and socket.gethostname() == '118ac2a4668c'
assert pathlib.Path('/.dockerenv').exists()
assert (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior = json.loads((ROOT / 'evidence/admit-node65-r511/result.json').read_text())
last = json.loads((ROOT / 'evidence/resume-node65-original-r520/result.json').read_text())
assert prior['operation_key'] == last['operation_key']
assert prior['identity'] == last['identity'] and prior['original_admission_intent'][0] == last['original_intent']
assert last.get('finished') and last.get('request_started') and last.get('request_returned')
assert last.get('returncode') == 1
OUT.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'operation_key': prior['operation_key'],
          'original_identity': prior['identity'], 'original_intent': prior['original_admission_intent'][0],
          'nodes': {}, 'complete': False}


def save():
    temp = OUT / 'result.tmp'
    temp.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    temp.replace(OUT / 'result.json')


def query(port, sql, params=None):
    conn = psycopg2.connect(host='127.0.0.1', port=port, user='postgres', dbname='postgres',
                            passfile=str(ROOT / 'pgpass'), connect_timeout=10,
                            options='-c statement_timeout=30000 -c lock_timeout=3000',
                            application_name='r526-node65-status-observe')
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()
    finally:
        conn.close()


queries = (
    ('local', "SELECT current_setting('pg_raft.node_id')::int, current_setting('data_directory'), "
              "partdist.pg_raft_node_identity_status(), current_setting('shardpg.first_shard_coordinator')"),
    ('group', 'SELECT state,current_term,leader_node_id,commit_index,last_applied '
              'FROM partdist.pg_raft_group_status() WHERE group_id=0'),
    ('membership', 'SELECT partdist.pg_raft_membership_status(0)'),
    ('registered65', 'SELECT partdist.pg_raft_registered_node_identity(65)'),
    ('node_map', 'SELECT node_id,hostname,port,status,display_name FROM partdist.node_map ORDER BY node_id'),
    ('citus', 'SELECT nodename,nodeport,isactive,noderole::text FROM pg_dist_node ORDER BY nodename,nodeport,noderole'),
    ('transactions', 'SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),'
                     '(SELECT count(*) FROM partdist.dtx_coord_tx)'),
    ('prepared', 'SELECT gid,prepared::text FROM pg_prepared_xacts ORDER BY gid'),
)
try:
    save()
    for node, port in NODES:
        entry = {'port': port, 'queries': {}}
        result['nodes'][str(node)] = entry
        for label, sql in queries:
            try:
                entry['queries'][label] = {'rows': query(port, sql)}
            except Exception as exc:
                entry['queries'][label] = {'error': repr(exc)}
            save()
    operation_queries = (
        ('status', 'SELECT partdist.scale_operation_status(%s)'),
        ('intent', 'SELECT identity,hostname,port,stage_id::text,address_id::text,activate_id::text '
                   'FROM partdist.node_admission_intent WHERE operation_key=%s'),
        ('changes', 'SELECT group_id,change_action,change_id::text FROM partdist.scale_operation_change '
                    'WHERE operation_key=%s ORDER BY group_id,change_action'),
    )
    result['operation'] = {}
    for label, sql in operation_queries:
        try:
            result['operation'][label] = {'rows': query(18732, sql, (prior['operation_key'],))}
        except Exception as exc:
            result['operation'][label] = {'error': repr(exc)}
        save()
    result['complete'] = True
    result['all_queries_succeeded'] = all('error' not in q for n in result['nodes'].values()
                                         for q in n['queries'].values()) and all(
                                             'error' not in q for q in result['operation'].values())
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()

print(json.dumps({'complete': result['complete'], 'all_queries_succeeded': result.get('all_queries_succeeded'),
                  'evidence': str(OUT)}))
