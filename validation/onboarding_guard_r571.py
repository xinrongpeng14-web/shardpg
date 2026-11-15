"""Test nested onboarding standalone guard on a real isolated coordinator.

One synthetic onboarding *journal* row is used solely to reach the guard;
no shard, placement, Raft membership, route or business result is fabricated.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import time
import traceback
import uuid

import psycopg2

root = Path('/work/scale-e2e-v8')
work = root / 'onboarding-r571'
out, runtime, data, sock, cert = (work / name for name in ('evidence', 'runtime', 'data', 'socket', 'certificate'))
assert os.geteuid() != 0 and Path('/.dockerenv').exists()
assert socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert not os.path.lexists(work)
with socket.socket() as probe:
    probe.bind(('127.0.0.1', 19107))
work.mkdir()
out.mkdir()
sock.mkdir()
cert.mkdir()
result = {'scope': __doc__, 'passed': False, 'steps': [], 'queries': []}


def save():
    (out / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str))


def run(label, cmd, timeout=300):
    entry = {'label': label, 'command': cmd, 'started': time.time()}
    result['steps'].append(entry)
    save()
    with (out / (label + '.log')).open('x') as log:
        p = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT, timeout=timeout,
                           env=dict(os.environ, TMPDIR=str(work)))
    entry.update(returncode=p.returncode, finished=time.time())
    save()
    if p.returncode:
        raise RuntimeError(label + ' failed; see log')
    return (out / (label + '.log')).read_text()


def sql(statement, args=(), transaction=False):
    entry = {'sql': statement, 'args': args, 'transaction': transaction}
    result['queries'].append(entry)
    conn = psycopg2.connect(host=str(sock), port=19107, user='postgres', dbname='postgres')
    conn.autocommit = not transaction
    try:
        with conn.cursor() as cur:
            cur.execute('SET statement_timeout=120000')
            cur.execute(statement, args)
            entry['result'] = cur.fetchall() if cur.description else None
    except psycopg2.Error as exc:
        entry['sqlstate'] = exc.pgcode
        entry['message'] = exc.diag.message_primary
        entry['detail'] = exc.diag.message_detail
    finally:
        conn.close()
        save()
    return entry


started = False
try:
    save()
    previous = root / 'onboarding-r567'
    evidence = json.loads((previous / 'evidence/result.json').read_text())
    assert next(s for s in evidence['steps'] if s['label'] == 'build')['returncode'] == 0
    src = Path('/source/pg-partdist-src')
    assert evidence['source_sha256'] == hashlib.sha256((src / 'src/dtx/dtx_coordinator.c').read_bytes()).hexdigest()
    sql_bytes = (src / 'sql/pg_partdist--1.0.sql').read_bytes()
    result['source_sql_sha256'] = hashlib.sha256(sql_bytes).hexdigest()
    run('copy_runtime', ['cp', '-a', '--reflink=auto', str(previous / 'runtime'), str(runtime)])
    for link in runtime.rglob('*'):
        if link.is_symlink():
            assert link.resolve(strict=False).is_relative_to(runtime)
    lib = runtime / 'lib/postgresql/pg_partdist.so'
    assert hashlib.sha256(lib.read_bytes()).hexdigest() == evidence['library_sha256']
    script = runtime / 'share/postgresql/extension/pg_partdist--1.0.sql'
    script.write_bytes(sql_bytes)
    pg = runtime / 'bin'
    cluster, incarnation = str(uuid.uuid4()), str(uuid.uuid4())
    result.update(cluster_uuid=cluster, incarnation=incarnation)
    run('initdb', [str(pg / 'pg_raft_initdb'), '--pg-bin', str(pg), '--node-id', '1',
                   '--cluster-uuid', cluster, '--bootstrap-voters', '1', '-D', str(data), '--',
                   '-U', 'postgres', '--no-locale', '--encoding=UTF8', '--auth=trust'])
    control = run('controldata', [str(pg / 'pg_controldata'), str(data)])
    match = re.search(r'^Database system identifier:\s*(\d+)\s*$', control, re.M)
    assert match
    system_identifier = match.group(1)
    run('genesis_create', [str(pg / 'pg_raft_node_genesis'), 'create', str(cert),
                           cluster, f'1:{system_identifier}:{incarnation}'])
    run('genesis_install', [str(pg / 'pg_raft_node_genesis'), 'install', str(data), str(cert),
                            '1', system_identifier, incarnation])
    with (data / 'postgresql.conf').open('a') as f:
        f.write(f"""
listen_addresses = '127.0.0.1'
port = 19107
unix_socket_directories = '{sock}'
shared_preload_libraries = 'citus,pg_partdist,pg_raft'
shared_buffers = '64MB'
max_connections = 40
max_worker_processes = 24
max_prepared_transactions = 40
fsync = on
full_page_writes = on
pg_raft.node_id = 1
pg_raft.raft_enabled = on
pg_raft.peers = '1@127.0.0.1:19107'
pg_raft.coordinator_node_id = 1
pg_raft.max_groups = 64
pg_partdist.tso_master = on
pg_partdist.tso_conninfo = 'host=127.0.0.1 port=19107 dbname=postgres user=postgres'
shardpg.first_shard_coordinator = on
citus.recover_2pc_interval = -1
""")
    (data / 'pg_hba.conf').write_text('local all all trust\nhost all all 127.0.0.1/32 trust\n')
    run('start', [str(pg / 'pg_ctl'), '-D', str(data), '-l', str(out / 'server.log'),
                  '-w', '-t', '120', 'start'], 150)
    started = True
    for statement in ('CREATE EXTENSION citus', 'CREATE EXTENSION pg_partdist', 'CREATE EXTENSION pg_raft'):
        item = sql(statement)
        assert 'sqlstate' not in item, item
    # Citus's own metadata-only coordinator setup, in this private fixture.
    item = sql("SELECT citus_set_coordinator_host('127.0.0.1',19107)")
    assert 'sqlstate' not in item, item
    role = sql("SELECT citus_is_coordinator(),current_setting('shardpg.first_shard_coordinator')")
    assert role.get('result') == [(True, 'on')], role
    assert 'sqlstate' not in sql('CREATE TABLE public.r571_guard (k integer)')
    assert 'sqlstate' not in sql("SELECT partdist.shardpg_install_onboarding_fence('public.r571_guard'::regclass::oid)")
    request = str(uuid.uuid4())
    # This diagnostic-only row binds a real local fenced table; deliberately no
    # Citus shard/placement or Raft data-group record is created.
    inserted = sql("INSERT INTO partdist.shardpg_onboarding_operation "
                   "(operation_id,table_oid,table_schema,table_name,table_relfilenode,cluster_uuid,requested_replicas) "
                   "SELECT %s::uuid,c.oid,n.nspname,c.relname,c.relfilenode,%s::uuid,1 "
                   "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                   "WHERE c.oid='public.r571_guard'::regclass", (request, cluster))
    assert 'sqlstate' not in inserted, inserted
    invocation = 'SELECT * FROM shardpg.resume_table_onboarding(%s)'
    check = sql(invocation, (request,))
    assert check.get('sqlstate') == '55000' and check.get('message') == 'onboarding table identity or Citus shard set changed', check
    rejected = sql(invocation, (request,), transaction=True)
    assert rejected.get('sqlstate') == '25001', rejected
    direct = sql("SELECT partdist.shardpg_onboarding_resume('public.r571_guard'::regclass)")
    assert direct.get('sqlstate') == '25001', direct
    after = sql("SELECT current_setting('shardpg.first_shard_coordinator'),"
                "(SELECT count(*) FROM pg_dist_shard WHERE logicalrelid='public.r571_guard'::regclass),"
                "(SELECT count(*) FROM partdist.shardpg_onboarding_shard WHERE operation_id=%s::uuid)", (request,))
    assert after.get('result') == [('on', 0, 0)], after
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    if started:
        lines = (data / 'postmaster.pid').read_text().splitlines()
        assert lines[1] == str(data) and int(lines[3]) == 19107
        run('stop', [str(runtime / 'bin/pg_ctl'), '-D', str(data), '-m', 'fast',
                     '-w', '-t', '120', 'stop'], 150)
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'evidence': str(out)}))
