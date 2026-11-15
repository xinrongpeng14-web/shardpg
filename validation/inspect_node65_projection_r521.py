#!/usr/bin/env python3
"""Observe node51 address projection on node65 without management requests.

Only fixed plain SELECTs on SQL tables are run in read-only transactions. SQL
raft_log is a projection, not authoritative RDL. This script also records a
bounded, preselected log excerpt and references earlier retirement evidence.
"""
import contextlib
import json
import os
import pathlib
import socket
import time
import traceback

import psycopg2

root = pathlib.Path('/work/scale-e2e-v8')
out = root / 'evidence/inspect-node65-projection-r521'
assert os.geteuid() != 0 and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old = json.loads(pathlib.Path('/source/validation/evidence_normal_remove_r406/finish-remove-only-r405/result.json').read_text())
assert old['passed'] and old['completed']['node_id'] == 51
out.mkdir(exist_ok=False)
r = {'scope': __doc__, 'started': time.time(), 'nodes': {},
     'previous_retired_identity': old['survivors']['1']['source_identity'],
     'previous_completed_removal': old['completed']}

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(r, ensure_ascii=False, indent=2, default=str))
    tmp.replace(out / 'result.json')

try:
    save()
    for node, port in ((1, 18732), (65, 18765)):
        with contextlib.closing(psycopg2.connect(host='127.0.0.1', port=port,
                user='postgres', dbname='postgres', passfile=str(root / 'pgpass'),
                connect_timeout=8, options='-c statement_timeout=20000 -c lock_timeout=2000',
                application_name='r521-select-node51-projection')) as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor() as cur:
                cur.execute("SELECT current_setting('pg_raft.node_id')::integer,current_setting('data_directory')")
                assert cur.fetchone() == (node, str(root / f'node{node}'))
                cur.execute('SELECT node_id,hostname,port,status,display_name FROM partdist.node_map WHERE node_id=51')
                mapping = cur.fetchall()
                cur.execute('SELECT nodename,nodeport,isactive,noderole::text FROM pg_dist_node WHERE nodeport=18751')
                citus = cur.fetchall()
                cur.execute("SELECT log_index,term,op_type,committed,payload->>'node_id',payload->>'hostname',"
                    "payload->>'port',payload->>'status' FROM partdist.raft_log WHERE group_id=0 "
                    "AND op_type='OP_NODE_STATUS' AND payload->>'node_id'='51' ORDER BY log_index DESC LIMIT 30")
                rows = cur.fetchall()
                r['nodes'][str(node)] = {'node_map_51': mapping, 'citus_port_18751': citus,
                                          'sql_raft_log_status_projection': rows}
                save()
    lines = (root / 'node65/shardpgctl.log').read_text(errors='replace').splitlines()
    excerpt = []
    for i, line in enumerate(lines):
        if (line.startswith('2026-11-09 16:51:27.000 UTC') and
                'node 51 address projection conflicts with its committed identity' in line):
            excerpt = lines[i:i+5]
            break
    assert excerpt and all(('password' not in line.lower()) for line in excerpt)
    r['target_log_excerpt'] = excerpt
    r['complete'] = True
except BaseException as exc:
    r['error'] = repr(exc)
    r['traceback'] = traceback.format_exc()
    raise
finally:
    r['finished'] = time.time()
    save()
print(json.dumps({'complete': r.get('complete', False), 'evidence': str(out)}))
