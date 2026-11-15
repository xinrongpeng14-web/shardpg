"""Exercise actual VACU table creation and transactions on the new r601 cluster.

This is an acceptance probe, not a fabricated replica fixture. If onboarding
or any prerequisite rejects the table, preserve the first error and stop.
"""
import json
import os
from pathlib import Path
import socket
import time
import traceback
import psycopg2

root = Path('/work/scale-e2e-v8')
work = root / 'normal-fgi-r606'
out = root / 'evidence/fgi-business-r606'
ports = {1: 19131, 2: 19132, 3: 19133}
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root / 'evidence/normal-fgi-r606/result.json').read_text())['passed']
assert json.loads((root / 'evidence/build-fgi-private-r601/result.json').read_text())['passed']
assert work.resolve() == work and work.is_dir() and not os.path.lexists(out)
out.mkdir()
result = {'scope': __doc__, 'started': time.time(), 'calls': [], 'passed': False}

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    os.replace(tmp, out / 'result.json')

def connect(node):
    return psycopg2.connect(host=str(work / 'socket'), port=ports[node], user='postgres',
                            dbname='postgres', connect_timeout=15,
                            options='-c statement_timeout=600000 -c lock_timeout=5000',
                            application_name='fgi-business-r606')

def execute(conn, node, sql, args=()):
    call = {'node': node, 'sql': sql, 'args': args, 'started': time.time()}
    result['calls'].append(call)
    save()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, args)
            call['rows'] = cur.fetchall() if cur.description else None
            return call['rows']
    except psycopg2.Error as exc:
        call['error'] = {'sqlstate': exc.pgcode, 'message': exc.diag.message_primary,
                         'detail': exc.diag.message_detail, 'hint': exc.diag.message_hint}
        raise
    finally:
        call['finished'] = time.time()
        save()

conn = None
try:
    save()
    result['nodes_before'] = {}
    for node in ports:
        with connect(node) as probe:
            probe.autocommit = True
            result['nodes_before'][node] = execute(probe, node,
                "SELECT current_setting('shardpg.first_shard_coordinator'), "
                "(SELECT count(*) FROM pg_prepared_xacts), partdist.dtx_pending_count(), "
                "partdist.pg_raft_membership_status(0)")
    conn = connect(1)
    conn.autocommit = True
    assert execute(conn, 1, 'SELECT citus_is_coordinator()') == [(True,)]
    execute(conn, 1, 'SET citus.shard_count=1')
    execute(conn, 1, 'CREATE TABLE public.fgi_business_r606 (id bigint PRIMARY KEY, value text NOT NULL)')
    execute(conn, 1, "SELECT create_distributed_table('public.fgi_business_r606','id')")
    execute(conn, 1, 'BEGIN')
    execute(conn, 1, "INSERT INTO public.fgi_business_r606 VALUES (601,'committed')")
    execute(conn, 1, 'COMMIT')
    assert execute(conn, 1, 'SELECT id,value FROM public.fgi_business_r606 WHERE id=601') == [(601, 'committed')]
    execute(conn, 1, 'BEGIN')
    execute(conn, 1, "UPDATE public.fgi_business_r606 SET value='rolled-back' WHERE id=601")
    execute(conn, 1, 'ROLLBACK')
    assert execute(conn, 1, 'SELECT id,value FROM public.fgi_business_r606 WHERE id=601') == [(601, 'committed')]
    result['nodes_after'] = {}
    for node in ports:
        with connect(node) as probe:
            probe.autocommit = True
            result['nodes_after'][node] = execute(probe, node,
                "SELECT current_setting('shardpg.first_shard_coordinator'), "
                "(SELECT count(*) FROM pg_prepared_xacts), partdist.dtx_pending_count()")
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    for node in ports:
        server = root / 'evidence/normal-fgi-r606' / ('server_' + str(node) + '.log')
        if server.is_file():
            with server.open('rb') as f:
                f.seek(max(0, server.stat().st_size - 250000))
                (out / ('failure-node' + str(node) + '.log')).write_bytes(f.read())
    raise
finally:
    if conn:
        conn.close()
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'evidence': str(out)}))
