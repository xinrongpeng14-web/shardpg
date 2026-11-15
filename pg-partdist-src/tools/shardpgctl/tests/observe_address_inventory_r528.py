"""Sample committed identities and local node_map on six disposable nodes.

No admission, migration, cleanup, or SQL row update is issued.  The identity
function may perform ordinary RDL recovery/file sync even in a read-only SQL
transaction.  This is not an atomic cluster snapshot or a deployment test.
"""
import json
import os
from pathlib import Path
import socket
import time
import traceback

import psycopg2

ROOT = Path('/work/scale-e2e-v8')
OUT = ROOT / 'evidence/address-inventory-observe-r528'
NODES = ((1, 18732), (2, 18733), (3, 18734), (47, 18747), (64, 18764), (65, 18765))
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior = json.loads((ROOT / 'evidence/compare-node65-compat-r509/result.json').read_text())
assert set(prior['nodes']) == {str(n) for n, _ in NODES}
OUT.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'nodes': {}}


def save():
    tmp = OUT / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    tmp.replace(OUT / 'result.json')


try:
    save()
    for node, port in NODES:
        db = psycopg2.connect(host='127.0.0.1', port=port, user='postgres', dbname='postgres',
            passfile=str(ROOT / 'pgpass'), connect_timeout=15,
            options='-c statement_timeout=60000 -c lock_timeout=2000',
            application_name='r528-inventory-observe')
        db.set_session(readonly=True, autocommit=True)
        try:
            with db.cursor() as cur:
                cur.execute("SELECT current_setting('pg_raft.node_id')::int,"
                            "current_setting('data_directory'),"
                            "(pg_catalog.pg_control_system()).system_identifier::text")
                observed = cur.fetchone()
                expected = prior['nodes'][str(node)]['identity']
                assert observed == (node, str(ROOT / f'node{node}'), expected['system_identifier'])
                cur.execute("""SELECT pg_catalog.jsonb_build_object(
                   'identities',partdist.pg_raft_registered_node_identities(),
                   'projection',(SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
                     'node_id',node_id,'hostname',hostname,'port',port,'status',status)
                     ORDER BY node_id),'[]'::jsonb) FROM partdist.node_map))::text""")
                result['nodes'][str(node)] = json.loads(cur.fetchone()[0])
                save()
        finally:
            db.close()
    result['complete'] = True
except BaseException as exc:
    result['error_type'] = type(exc).__name__
    result['error'] = str(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()
print(json.dumps({'complete': result.get('complete', False), 'evidence': str(OUT)}))
