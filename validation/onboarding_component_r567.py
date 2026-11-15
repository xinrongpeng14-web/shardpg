"""Install the actual onboarding SQL and test the exact standalone guard.

Only a new private runtime and one new server in the designated disposable
container are used. This does not claim data-group or product-flow acceptance.
"""
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import time
import traceback
import uuid

import psycopg2

root = Path('/work/scale-e2e-v8')
run_id = os.environ.get('SHARDPG_ONBOARDING_TEST_RUN', 'r567')
assert run_id in ('r567', 'r568', 'r569', 'r570', 'r572', 'r573')
work = root / ('onboarding-' + run_id)
source = Path('/source/pg-partdist-src')
previous_build = (root / 'onboarding-r572/build' if run_id == 'r573' else
                  root / 'onboarding-r567/build' if run_id == 'r572' else
                  root / 'build-current-extensions-r548/pg-partdist-src')
previous_runtime = root / 'runtime-self-genesis-r554'
assert os.geteuid() != 0 and Path('/.dockerenv').exists()
assert socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert not os.path.lexists(work)
with socket.socket() as probe:
    probe.bind(('127.0.0.1', 19107))
work.mkdir()
out, build, runtime, data = (work / x for x in ('evidence', 'build', 'runtime', 'data'))
out.mkdir()
sock = work / 'socket'
sock.mkdir()
result = {'scope': __doc__, 'passed': False, 'steps': [], 'checks': [], 'port': 19107}


def save():
    (out / 'result.json').write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))


def run(label, cmd, timeout=1200):
    record = {'label': label, 'command': cmd, 'started': time.time()}
    result['steps'].append(record)
    save()
    with (out / (label + '.log')).open('x') as log:
        process = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT,
                                 timeout=timeout, env=dict(os.environ, TMPDIR=str(work)))
    record.update(returncode=process.returncode, finished=time.time())
    save()
    if process.returncode:
        raise RuntimeError(label + ' failed; inspect log')


def query(sql, *, transactional=False):
    record = {'sql': sql, 'transactional': transactional}
    result['checks'].append(record)
    conn = psycopg2.connect(host=str(sock), port=19107, user='postgres', dbname='postgres')
    conn.autocommit = not transactional
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            record['result'] = cur.fetchall() if cur.description else None
    except psycopg2.Error as exc:
        record['sqlstate'] = exc.pgcode
        record['message'] = exc.diag.message_primary
        record['detail'] = exc.diag.message_detail
    finally:
        conn.close()
        save()
    return record


started = False
try:
    save()
    result['source_sha256'] = hashlib.sha256((source / 'src/dtx/dtx_coordinator.c').read_bytes()).hexdigest()
    sql_bytes = (source / 'sql/pg_partdist--1.0.sql').read_bytes()
    result['sql_sha256'] = hashlib.sha256(sql_bytes).hexdigest()
    if run_id in ('r567', 'r572', 'r573'):
        run('copy_build', ['cp', '-a', '--reflink=auto', str(previous_build), str(build)])
        changed = []
        for path in source.rglob('*'):
            if not path.is_file() or not (path.suffix in ('.c', '.h') or path.name == 'Makefile'):
                continue
            dst = build / path.relative_to(source)
            assert dst.is_file() and not dst.is_symlink()
            if dst.read_bytes() != path.read_bytes():
                changed.append(str(path.relative_to(source)))
                dst.write_bytes(path.read_bytes())
        result['updated_source_files'] = changed
        result['source_snapshot_sha256'] = {
            str(path.relative_to(build)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in build.rglob('*')
            if path.is_file() and (path.suffix in ('.c', '.h') or path.name == 'Makefile')}
        command = ['make', '-C', str(build), '-j1',
                   'PG_CONFIG=/work/pg-install-r506-legacy/bin/pg_config', 'SHARDPG_FAULT_TESTING=1']
        if run_id in ('r572', 'r573'):
            # A diagnostic build; unchanged objects retain the previous O2
            # flags while recompiled objects use O0. Do not ship this runtime.
            command.append('CFLAGS=-O0 -fPIC -fvisibility=hidden')
        run('build', command)
        run('copy_runtime', ['cp', '-a', '--reflink=auto', str(previous_runtime), str(runtime)])
    else:
        prior = json.loads((root / 'onboarding-r567/evidence/result.json').read_text())
        assert prior['source_sha256'] == result['source_sha256']
        assert next(x for x in prior['steps'] if x['label'] == 'build')['returncode'] == 0
        assert prior.get('library_sha256')
        run('copy_runtime', ['cp', '-a', '--reflink=auto',
                             str(root / 'onboarding-r567/runtime'), str(runtime)])
    for link in runtime.rglob('*'):
        if link.is_symlink():
            assert link.resolve(strict=False).is_relative_to(runtime)
    lib = runtime / 'lib/postgresql/pg_partdist.so'
    sql_script = runtime / 'share/postgresql/extension/pg_partdist--1.0.sql'
    assert lib.is_file() and not lib.is_symlink() and sql_script.is_file() and not sql_script.is_symlink()
    if run_id in ('r567', 'r572', 'r573'):
        shutil.copyfile(build / 'pg_partdist.so', lib)
    else:
        assert hashlib.sha256(lib.read_bytes()).hexdigest() == prior['library_sha256']
    sql_script.write_bytes(sql_bytes)
    result['library_sha256'] = hashlib.sha256(lib.read_bytes()).hexdigest()
    result['installed_sql_sha256'] = hashlib.sha256(sql_script.read_bytes()).hexdigest()
    assert result['sql_sha256'] == result['installed_sql_sha256']
    pg = runtime / 'bin'
    run('initdb', [str(pg / 'initdb'), '-D', str(data), '-U', 'postgres', '--no-locale',
                   '--encoding=UTF8', '--auth=trust'])
    with (data / 'postgresql.conf').open('a') as f:
        f.write(f"""
listen_addresses = ''
port = 19107
unix_socket_directories = '{sock}'
shared_preload_libraries = 'citus,pg_partdist,pg_raft'
shared_buffers = '64MB'
max_connections = 24
max_worker_processes = 16
max_prepared_transactions = 20
pg_raft.node_id = 1
pg_raft.coordinator_node_id = 1
pg_raft.raft_enabled = off
shardpg.first_shard_coordinator = on
citus.recover_2pc_interval = -1
""")
    run('start', [str(pg / 'pg_ctl'), '-D', str(data), '-l', str(out / 'server.log'),
                  '-w', '-t', '90', 'start'], timeout=120)
    started = True
    assert query('CREATE EXTENSION citus').get('sqlstate') is None
    assert query('CREATE EXTENSION pg_partdist').get('sqlstate') is None
    assert query('CREATE EXTENSION pg_raft').get('sqlstate') is None
    request = str(uuid.uuid4())
    call = "shardpg.resume_table_onboarding('" + request + "')"
    valid = query('SELECT * FROM ' + call)
    # This fresh single-node component fixture is intentionally not a Citus
    # coordinator. Reaching this role check proves the standalone guard let
    # the exact API through; it must not be mistaken for onboarding success.
    assert valid.get('sqlstate') == '42501' and valid.get('message') == 'table onboarding must connect to the Citus coordinator as superuser', valid
    for statement in (
        'SELECT * FROM ' + call + ' WHERE true',
        'SELECT step FROM ' + call,
        'SELECT * FROM ' + call + ' JOIN (SELECT 1) x ON true',
        'WITH x AS (SELECT 1) SELECT * FROM ' + call,
        'SELECT * FROM ' + call + '; SELECT 1',
        "SELECT * FROM shardpg.resume_table_onboarding(upper('" + request + "'))",
        'SELECT * FROM ' + call + ' ORDER BY step',
    ):
        check = query(statement)
        assert check.get('sqlstate') == '25001', check
    check = query('SELECT * FROM ' + call, transactional=True)
    assert check.get('sqlstate') == '25001', check
    if run_id in ('r570', 'r572', 'r573'):
        # The older internal helper performs autonomous RPCs. It must reject
        # direct entry even when the supplied regclass actually exists.
        direct = "SELECT partdist.shardpg_onboarding_resume('pg_class'::regclass)"
        check = query(direct)
        assert check.get('sqlstate') == '25001', check
        check = query(direct, transactional=True)
        assert check.get('sqlstate') == '25001', check
        setting = query("SELECT current_setting('shardpg.first_shard_coordinator')")
        assert setting.get('result') == [('on',)], setting
        gate = query('SELECT partdist.shardpg_onboarding_protocol_version()')
        assert gate.get('result') == [(0,)], gate
        ddl = query('CREATE TABLE r570_guard (a int, SHARD KEY (a))')
        assert ddl.get('sqlstate') == '0A000', ddl
        verify = query("SELECT current_setting('shardpg.first_shard_coordinator'),to_regclass('public.r570_guard')")
        assert verify.get('result') == [('on', None)], verify
    if run_id in ('r572', 'r573'):
        uuid_literal = str(uuid.uuid4())
        receipt_call = "SELECT partdist.shard_mvcc_onboarding_register(123,'" + uuid_literal + "'::uuid)"
        failure = query(receipt_call)
        assert failure.get('sqlstate') is not None, failure
        rejected = query(receipt_call, transactional=True)
        assert rejected.get('sqlstate') == '25001', rejected
    if run_id == 'r573':
        created = query('CREATE TABLE public.r573_existing (a integer)')
        assert 'sqlstate' not in created, created
        context = query("SELECT partdist.shardpg_fence_context_valid('public.r573_existing'::regclass::oid)")
        assert context.get('result') == [(False,)], context
        fence = query("SELECT partdist.shardpg_install_onboarding_fence('public.r573_existing'::regclass::oid)")
        assert fence.get('sqlstate') == '55000' and 'same-transaction CREATE context' in fence.get('message', ''), fence
        begin = query("SELECT partdist.shardpg_onboarding_begin('public.r573_existing'::regclass,1)")
        assert begin.get('sqlstate') == '55000' and 'same-transaction CREATE context' in begin.get('message', ''), begin
        combined = query("BEGIN; CREATE TABLE public.r573_transaction (a integer); "
                         "SELECT partdist.shardpg_install_onboarding_fence('public.r573_transaction'::regclass::oid); COMMIT")
        assert combined.get('sqlstate') == '55000', combined
        after = query("SELECT to_regclass('public.r573_transaction'),"
                      "(SELECT count(*) FROM pg_constraint WHERE conrelid='public.r573_existing'::regclass "
                      "AND conname='shardpg_onboarding_write_fence'),"
                      "current_setting('shardpg.first_shard_coordinator')")
        assert after.get('result') == [(None, 0, 'on')], after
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
                     '-w', '-t', '90', 'stop'], timeout=120)
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'evidence': str(out)}))
