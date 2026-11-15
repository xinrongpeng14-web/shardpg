"""Read-only comparison of function catalog attributes on six fixture nodes.

Records function-definition hashes, attributes, and extension ownership; no
claims are made about native ABI compatibility or extension-upgrade safety.
"""
import hashlib
import json
import os
import pathlib
import socket
import time
import traceback

import psycopg2

root = pathlib.Path('/work/scale-e2e-v8')
assert os.geteuid() != 0 and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out = root / 'evidence/compare-node65-fields-r512'
out.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'nodes': {}}

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    tmp.replace(out / 'result.json')

fields = ('definition_sha256', 'owner', 'acl', 'secdef', 'volatility',
          'parallel', 'config', 'extensions')
try:
    save()
    for node, port in ((1, 18732), (2, 18733), (3, 18734), (47, 18747),
                       (64, 18764), (65, 18765)):
        conn = psycopg2.connect(host='127.0.0.1', port=port, user='postgres',
            dbname='postgres', passfile=str(root / 'pgpass'), connect_timeout=20,
            options='-c statement_timeout=60000 -c lock_timeout=2000',
            application_name='r512-function-fields')
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT current_setting('pg_raft.node_id')::int,current_setting('data_directory')")
                assert cur.fetchone() == (node, str(root / f'node{node}'))
                cur.execute("""SELECT n.nspname,p.proname,pg_get_function_identity_arguments(p.oid),
                    pg_get_functiondef(p.oid),pg_get_userbyid(p.proowner),p.proacl::text,
                    p.prosecdef,p.provolatile,p.proparallel,p.proconfig,
                    coalesce((SELECT array_agg(e.extname ORDER BY e.extname)
                        FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid
                        WHERE d.classid='pg_proc'::regclass AND d.objid=p.oid
                        AND d.refclassid='pg_extension'::regclass AND d.deptype='e'), '{}'::name[])
                    FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
                    WHERE n.nspname IN ('partdist','shardpg') AND p.prokind IN ('f','p')
                    ORDER BY 1,2,3""")
                items = {}
                for schema, name, args, definition, *attributes in cur.fetchall():
                    key = f'{schema}.{name}({args})'
                    values = [hashlib.sha256(definition.encode()).hexdigest(), *attributes]
                    items[key] = dict(zip(fields, values))
                result['nodes'][str(node)] = items
                save()
        finally:
            conn.close()
    base = result['nodes']['1']
    result['differences'] = {}
    for node in ('2', '3', '47', '64', '65'):
        other = result['nodes'][node]
        common = base.keys() & other.keys()
        changed = {k: {field: [base[k][field], other[k][field]]
                       for field in fields if base[k][field] != other[k][field]}
                   for k in sorted(common) if base[k] != other[k]}
        result['differences'][node] = {'missing': sorted(base.keys() - other.keys()),
            'extra': sorted(other.keys() - base.keys()), 'changed': changed}
    result['node64_equals_node65'] = result['nodes']['64'] == result['nodes']['65']
    result['complete'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()
print(json.dumps({'complete': result.get('complete', False),
                  'node64_equals_node65': result.get('node64_equals_node65'),
                  'evidence': str(out)}))
