"""Real public SHARD KEY DDL on five native-bound disposable nodes.

Tests empty schema/native Citus 2PC and physical receipts only. Pending data
admission is not table activation, a business transaction or migration pass.
"""
import argparse
import ctypes
import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import shutil
import socket
import subprocess
import time
import traceback

import psycopg2

p = argparse.ArgumentParser()
p.add_argument('--run', required=True)
p.add_argument('--build', required=True)
p.add_argument('--default-timeouts', action='store_true')
a = p.parse_args()
assert re.fullmatch(r'schema-native-r[0-9]+', a.run)
assert re.fullmatch(r'driver-replay-r[0-9]+', a.build)
assert socket.gethostname() == '118ac2a4668c'
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0
base = Path('/work/scale-e2e-v8/normal-current-afa936b')
prefix = base/'driver-kernel-r5/install'
accepted = json.loads((base/a.build/'result.json').read_text())
assert accepted['passed']
for path, sha in accepted['artifacts'].items():
    assert hashlib.sha256(Path(path).read_bytes()).hexdigest() == sha
source = {n: base/f'cluster/control-bootstrap-r2/node{n}' if n < 4 else base/f'admission/node{n}'
          for n in [1, 2, 3, 79, 80]}
ports = {1: 19371, 2: 19372, 3: 19373, 79: 19379, 80: 19380}
root = base/a.run
assert not root.exists()
passfile = base/'admission/pgpass'
account = pwd.getpwnam('postgres')


def processes():
    state = {'postgres': [], 'zombies': []}
    for f in Path('/proc').glob('[0-9]*/status'):
        try:
            status = f.read_text()
            name = (f.parent/'comm').read_text().strip()
        except FileNotFoundError:
            continue
        if name == 'postgres': state['postgres'].append(int(f.parent.name))
        if 'State:\tZ' in status: state['zombies'].append(int(f.parent.name))
    return state


assert not any(processes().values()), processes()
for directory in source.values():
    assert not (directory/'postmaster.pid').exists()
    assert not any(f.is_symlink() for f in directory.rglob('*'))
root.mkdir()
os.chown(root, account.pw_uid, account.pw_gid)
(root/'socket').mkdir()
os.chown(root/'socket', account.pw_uid, account.pw_gid)
data = {n: root/f'node{n}' for n in ports}
connections = {}
started = set()
result = {'passed': False, 'scope': __doc__, 'commands': [], 'queries': [], 'build': accepted['artifacts']}
(root/'test-script.py').write_bytes(Path(__file__).read_bytes())


def save():
    (root/'result.json').write_text(json.dumps(result, indent=2, default=str))


def hashes():
    return {str(f): hashlib.sha256(f.read_bytes()).hexdigest()
            for d in source.values() for f in d.rglob('*') if f.is_file()}


original = hashes()
result['original_source_sha256'] = original
save()


def run(command, label, check=True, private_input=None, redact=None):
    argv = ['runuser', '-u', 'postgres', '--']+list(map(str, command))
    r = subprocess.run(argv, capture_output=True, text=True, timeout=60, input=private_input,
                       env=dict(os.environ, PGPASSFILE=str(passfile)))
    if redact:
        r.stdout = r.stdout.replace(redact, '[REDACTED FIXTURE CREDENTIAL]')
        r.stderr = r.stderr.replace(redact, '[REDACTED FIXTURE CREDENTIAL]')
    (root/(label+'.stdout')).write_text(r.stdout)
    (root/(label+'.stderr')).write_text(r.stderr)
    result['commands'].append({'label': label, 'argv': argv, 'returncode': r.returncode})
    save()
    if check: assert r.returncode == 0, (label, r.stderr[-2000:])
    return r


def query(node, sql, params=None, error=None):
    item = {'node': node, 'sql': sql, 'parameters': params}
    result['queries'].append(item)
    try:
        with connections[node].cursor() as c:
            c.execute(sql, params)
            item['rows'] = c.fetchall() if c.description else None
            assert not error, ('expected rejection', error)
            return item['rows']
    except psycopg2.Error as e:
        item['error'] = {'sqlstate': e.pgcode, 'primary': e.diag.message_primary,
                         'detail': e.diag.message_detail, 'hint': e.diag.message_hint}
        if error:
            assert e.pgcode == error, item['error']
            return item['error']
        raise
    finally:
        save()


def start(n):
    log = root/f'node{n}.log'
    log.touch(); os.chown(log, account.pw_uid, account.pw_gid)
    options = ' '.join(['-c data_directory='+str(data[n]), '-c port='+str(ports[n]),
        '-c listen_addresses=127.0.0.1', '-c shared_preload_libraries=citus,pg_partdist,pg_raft',
        '-c dynamic_library_path='+str(prefix/'lib/postgresql'),
        '-c unix_socket_directories='+str(root/'socket'), '-c logging_collector=off',
        '-c log_statement=all', '-c external_pid_file='+str(root/f'node{n}.pid')])
    if a.default_timeouts:
        options+=' -c pg_raft.election_timeout_ms=1500 -c pg_raft.heartbeat_ms=400'
        options+=' -c shardpg.prepare_timeout_ms=30000 -c shardpg.coordinate_timeout_ms=180000'
    started.add(n)
    run([prefix/'bin/pg_ctl', '-D', data[n], '-l', log, '-o', options, '-w', '-t', '30', 'start'], f'start-{n}')
    connect(n)


def connect(n):
    c = psycopg2.connect(host='127.0.0.1', port=ports[n], user='postgres', dbname='postgres',
        passfile=str(passfile), connect_timeout=5, options='-c statement_timeout=45000')
    c.autocommit = True; connections[n] = c
    assert query(n, 'SHOW data_directory') == [(str(data[n]),)]
    assert query(n, 'SHOW shardpg.first_shard_coordinator') == [('on',)]
    if a.default_timeouts:
        profile=query(n,"SELECT name,setting::integer,boot_val::integer FROM pg_settings WHERE name IN "
            "('pg_raft.election_timeout_ms','pg_raft.heartbeat_ms','shardpg.prepare_timeout_ms',"
            "'shardpg.coordinate_timeout_ms') ORDER BY name")
        assert len(profile)==4 and all(value==boot for name,value,boot in profile),profile
        result.setdefault('observed_default_timeouts',{})[n]=profile
    query(n, 'SET citus.override_table_visibility=off')


try:
    for n, d in source.items():
        shutil.copytree(d, data[n])
        subprocess.run(['chown', '-R', 'postgres:postgres', str(data[n])], check=True)
        # Configure authentication BEFORE running the actual consensus
        # cluster. The single-user preparation performs only local ALTER ROLE,
        # with all preload hooks absent; no Raft/data test runs in that mode.
        # This avoids a mid-write SIGHUP just to prepare an old trust fixture.
        password = (base/'admission/password').read_text().strip()
        assert password and '\n' not in password and '\x00' not in password
        literal = "E'"+password.replace('\\', '\\\\').replace("'", "''")+"'"
        native_before = {str(f): hashlib.sha256(f.read_bytes()).hexdigest()
                         for f in data[n].glob('pg_raft*') if f.is_file()}
        run([prefix/'bin/postgres', '--single', '-D', data[n],
             '-c', 'shared_preload_libraries=', '-c', 'session_preload_libraries=',
             '-c', 'local_preload_libraries=', '-c', 'logging_collector=off',
             '-c', 'log_statement=none', 'postgres'], f'prepare-local-auth-{n}',
            private_input='ALTER ROLE postgres PASSWORD '+literal+';\n', redact=password)
        assert native_before == {str(f): hashlib.sha256(f.read_bytes()).hexdigest()
                                 for f in data[n].glob('pg_raft*') if f.is_file()}
        hba = data[n]/'pg_hba.conf'
        hba.write_text('host all all 127.0.0.1/32 scram-sha-256\n'+hba.read_text())
        del password, literal
    for n in ports:
        start(n)
    result['fixture_scram_configured'] = True
    deadline = time.monotonic()+75
    while True:
        states = {n: query(n, 'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in ports}
        leaders = [n for n, s in states.items() if s and s['role'] == 'leader']
        if len(leaders) == 1 and all(s and s['committed_voters'] == list(ports) and s['phase'] == 'stable' for s in states.values()): break
        assert time.monotonic() < deadline, states
        time.sleep(.3)
    for n in ports:
        # A supported upgrade installs new objects locally; no other runtime
        # or directory is used, and this does not manufacture a data history.
        query(n, 'BEGIN')
        query(n, 'SET LOCAL citus.enable_ddl_propagation=off')
        query(n, Path('/source/pg-partdist-src/sql/schema_creation.sql').read_text())
        query(n, Path('/source/pg-partdist-src/sql/node_recovery.sql').read_text())
        query(n, 'COMMIT')
    result['initial_nodes'] = {n: query(n, 'SELECT nodename,nodeport,groupid,shouldhaveshards,isactive FROM pg_dist_node ORDER BY nodeid') for n in ports}
    result['runtime_hooks'] = {n: query(n, 'SELECT partdist.worker_create_capabilities()')[0][0] for n in ports}
    result['module_paths'] = {n: query(n, "SELECT DISTINCT probin FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='partdist' AND probin IS NOT NULL") for n in ports}
    # Five real postmasters share this container's two CPUs. This is the
    # startup recovery bound, not a change to quorum or election timeouts.
    # Retain every observation and require actual native recovery on ALL
    # nodes before allowing the public CREATE below.
    recovery_started=time.monotonic()
    deadline = recovery_started+90
    while True:
        readiness = {n: query(n, 'SELECT partdist.node_recovery_ready(),partdist.demux_is_ready()')[0] for n in ports}
        if all(r == (True, True) for r in readiness.values()): break
        assert time.monotonic() < deadline, readiness
        time.sleep(.3)
    result['initial_native_recovery_seconds']=time.monotonic()-recovery_started
    query(1, "SELECT partdist.schema_create_grant('11111111-2222-4333-8444-555555555555'::uuid)", error='28000')
    query(1, 'BEGIN')
    query(1, 'CREATE TABLE blocked_in_transaction(id int PRIMARY KEY, SHARD KEY(id) SHARDS 4 REPLICAS 2)', error='25001')
    query(1, 'ROLLBACK')
    # Compile/cache a trigger INSERT before the native schema scope exists.
    # The original CREATE must still reject it at ExecutorStart and roll back
    # both the logical relation and any attempted business side effect.
    query(1, 'SET citus.enable_ddl_propagation=off')
    query(1, 'CREATE TABLE public.schema_ddl_audit(marker int)')
    query(1, "CREATE FUNCTION public.schema_ddl_audit_event() RETURNS event_trigger LANGUAGE plpgsql AS $$"
             "BEGIN INSERT INTO public.schema_ddl_audit VALUES(1); END $$")
    query(1, "CREATE EVENT TRIGGER schema_ddl_audit_event ON ddl_command_end WHEN TAG IN ('CREATE TABLE') "
             "EXECUTE FUNCTION public.schema_ddl_audit_event()")
    query(1, 'CREATE TABLE public.schema_ddl_warmup(id int)')
    assert query(1, 'SELECT count(*) FROM public.schema_ddl_audit') == [(1,)]
    query(1, 'RESET citus.enable_ddl_propagation')
    query(1, 'CREATE TABLE public.scope_rollback(id int PRIMARY KEY, SHARD KEY(id) SHARDS 4 REPLICAS 2)', error='0A000')
    assert query(1, 'SELECT count(*) FROM public.schema_ddl_audit') == [(1,)]
    assert query(1, "SELECT to_regclass('public.scope_rollback') IS NULL") == [(True,)]
    query(1, 'SET citus.enable_ddl_propagation=off')
    query(1, 'DROP EVENT TRIGGER schema_ddl_audit_event')
    query(1, 'DROP FUNCTION public.schema_ddl_audit_event()')
    query(1, 'RESET citus.enable_ddl_propagation')
    result['cached_trigger_business_write_refused_and_create_rolled_back'] = True
    ddl = '''CREATE TABLE customer (
      c_w_id int NOT NULL, c_d_id int NOT NULL, c_id int NOT NULL,
      c_first varchar(16), c_middle char(2), c_last varchar(16),
      c_street_1 varchar(20), c_street_2 varchar(20), c_city varchar(20),
      c_state char(2), c_zip char(9), c_phone char(16), c_since timestamp,
      c_credit char(2), c_credit_lim numeric(12,2), c_discount numeric(4,4),
      c_balance numeric(12,2), c_ytd_payment numeric(12,2), c_payment_cnt int,
      c_delivery_cnt int, c_data varchar(500),
      PRIMARY KEY(c_w_id,c_d_id,c_id), SHARD KEY(c_w_id) SHARDS 4 REPLICAS 2)'''
    pending = query(1, ddl, error='55000')
    assert 'awaiting replica onboarding' in pending['primary'], pending
    assert query(1, "SELECT count(*) FROM pg_dist_shard WHERE logicalrelid='customer'::regclass") == [(4,)]
    receipts = {}
    for n in ports:
        assert query(n, 'SHOW shardpg.first_shard_coordinator') == [('on',)]
        assert query(n, 'SELECT count(*) FROM pg_prepared_xacts') == [(0,)]
        receipts[n] = query(n, 'SELECT request::text,shard_id,relation_oid,relfilenumber,creation_xid::text,authorization_frame '
                              'FROM partdist.shardpg_schema_creation_receipt ORDER BY shard_id')
    assert sum(len(rows) for rows in receipts.values()) == 4, receipts
    result['physical_receipts'] = receipts
    query(1, 'SELECT count(*) FROM customer', error='55000')
    query(1, 'SELECT (WITH x AS (SELECT * FROM customer) SELECT count(*) FROM x)', error='55000')
    for n, rows in receipts.items():
        for row in rows:
            assert query(n, 'SELECT count(*) FROM public.customer_'+str(row[1])) == [(0,)]
    query(1, 'INSERT INTO customer(c_w_id,c_d_id,c_id) VALUES(1,1,1)', error='55000')
    # The source scope ended at the schema commit: receipts cannot reissue a
    # live creation grant, even though their UUID remains visible in PG WAL.
    for rows in receipts.values():
        for row in rows:
            query(1, 'SELECT partdist.schema_create_grant(%s::uuid)', (row[0],), error='28000')
    result['native_2pc_log_evidence'] = {}
    for n, rows in receipts.items():
        if not rows: continue
        lines = (root/f'node{n}.log').read_text().splitlines()
        evidence = [line for line in lines if 'statement: PREPARE TRANSACTION' in line or 'statement: COMMIT PREPARED' in line]
        assert any('PREPARE TRANSACTION' in line for line in evidence), (n, evidence)
        assert any('COMMIT PREPARED' in line for line in evidence), (n, evidence)
        result['native_2pc_log_evidence'][n] = evidence
    result['pending_schema_persisted'] = True
    result['business_admission_accepted'] = False
    result['passed'] = True
except BaseException:
    result['error'] = traceback.format_exc()
    raise
finally:
    for n in sorted(started, reverse=True):
        if n in connections: connections.pop(n).close()
        if not (data[n]/'postmaster.pid').exists(): continue
        r = run([prefix/'bin/pg_ctl', '-D', data[n], '-w', '-t', '25', '-m', 'fast', 'stop'], f'stop-{n}', check=False)
        if r.returncode:
            run([prefix/'bin/pg_ctl', '-D', data[n], '-w', '-t', '15', '-m', 'immediate', 'stop'], f'stop-immediate-{n}')
    for _ in range(100):
        while True:
            try:
                pid, _ = os.waitpid(-1, os.WNOHANG)
                if not pid: break
            except ChildProcessError: break
        if not any(processes().values()): break
        time.sleep(.05)
    result['source_unchanged'] = original == hashes()
    result['cleanup'] = processes()
    save()
    assert result['source_unchanged'] and not any(result['cleanup'].values()), result['cleanup']
print(json.dumps({'passed': result['passed'], 'queries': len(result['queries']), 'result': str(root/'result.json')}))
