#!/usr/bin/env python3
"""Run one real node65 admission through the CLI in the disposable fixture.

DESIGNED BUT NOT EXECUTED.  Verify this script and all live preconditions before
use.  Nonzero exit, lost connection, process termination and timeout do not
prove the request failed; inspect the original key and all consensus state.
This test uses a legacy-compatible private runtime, not the current full build.
"""
import contextlib
import hashlib
import json
import os
import pathlib
import socket
import subprocess
import time
import traceback

import psycopg2

ROOT = pathlib.Path('/work/scale-e2e-v8')
NODES = ((1, 18732), (2, 18733), (3, 18734), (47, 18747), (64, 18764))
ALL_NODES = NODES + ((65, 18765),)
EXPECTED_VOTERS = [1, 2, 3, 47, 64]
KNOWN_DIAGNOSTICS = {
    'partdist.r52_runtime_diagnostic()', 'partdist.r60_runtime_diagnostic()',
    'partdist.r64_runtime_diagnostic()', 'partdist.r61_lock_after(integer, boolean)',
    'partdist.r61_lock_before(integer, boolean)',
}
CLI = pathlib.Path('/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py')
OUT = ROOT / 'evidence/admit-node65-r511'

assert os.geteuid() != 0 and socket.gethostname() == '118ac2a4668c'
assert pathlib.Path('/.dockerenv').exists()
assert (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((ROOT / 'evidence/prepare-node65-r507/result.json').read_text())['passed']
package = json.loads((ROOT / 'evidence/prepare-runtime65-r506/result.json').read_text())
parser_check = json.loads((ROOT / 'evidence/check-error-output-r504/result.json').read_text())
assert package['passed'] and parser_check['passed']
assert hashlib.sha256(CLI.read_bytes()).hexdigest() == parser_check['cli_sha256']

# Exclusive directory prevents an accidental second invocation of this test.
OUT.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'request_started': False,
          'request_returned': False, 'request_status': 'not_submitted',
          'cli_sha256': parser_check['cli_sha256'], 'nodes': {}, 'checks': {}}


def save():
    temp = OUT / 'result.tmp'
    temp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    temp.replace(OUT / 'result.json')


def connect(port):
    conn = psycopg2.connect(host='127.0.0.1', port=port, user='postgres', dbname='postgres',
                            passfile=str(ROOT / 'pgpass'), connect_timeout=20,
                            options='-c statement_timeout=60000 -c lock_timeout=2000',
                            application_name='r511-real-node65-admission')
    conn.autocommit = True
    return conn


def query(port, statement, params=None):
    with contextlib.closing(connect(port)) as conn:
        with conn.cursor() as cur:
            cur.execute(statement, params)
            return cur.fetchall()


def function_catalog(port):
    rows = query(port, """SELECT n.nspname,p.proname,pg_get_function_identity_arguments(p.oid),
        pg_get_functiondef(p.oid),pg_get_userbyid(p.proowner),p.proacl::text,
        p.prosecdef,p.provolatile,p.proparallel,p.proconfig,
        coalesce((SELECT array_agg(e.extname ORDER BY e.extname) FROM pg_depend d
          JOIN pg_extension e ON e.oid=d.refobjid WHERE d.classid='pg_proc'::regclass
          AND d.objid=p.oid AND d.refclassid='pg_extension'::regclass AND d.deptype='e'),
          '{}'::name[])
      FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
      WHERE n.nspname IN ('partdist','shardpg') AND p.prokind IN ('f','p') ORDER BY 1,2,3""")
    return {schema + '.' + name + '(' + args + ')': values
            for schema, name, args, *values in rows}


def check_live_compatibility():
    """Compare all SQL bodies/attributes; classify old extension dependencies.

    Extension ownership differs historically and affects upgrade/drop behavior.
    We do not alter catalogs or treat that difference as general compatibility.
    Compare node65's complete catalog with already-active node64, then compare
    executable attributes with every existing voter, allowing only diagnostic
    functions and extension dependencies to differ.  r509 recorded table shapes.
    """
    previous = json.loads((ROOT / 'evidence/compare-node65-compat-r509/result.json').read_text())
    snapshots = previous['nodes']
    assert set(snapshots) == {str(n) for n, _ in ALL_NODES}
    assert all(snapshots[str(n)]['versions'] == snapshots['1']['versions'] for n, _ in ALL_NODES)
    assert all(snapshots[str(n)]['tables'] == snapshots['1']['tables'] for n, _ in ALL_NODES)
    catalog = {str(n): function_catalog(port) for n, port in ALL_NODES}
    assert catalog['64'] == catalog['65'], 'new node catalog differs from active node64'
    base = catalog['64']
    differences = {}
    for n, _ in NODES:
        other = catalog[str(n)]
        presence = sorted(set(base) ^ set(other))
        assert set(presence) <= KNOWN_DIAGNOSTICS, (n, presence)
        changed = sorted(k for k in set(base) & set(other) if base[k][:-1] != other[k][:-1])
        assert not changed, (n, changed)
        extension_only = sorted(k for k in set(base) & set(other) if base[k][-1] != other[k][-1])
        differences[str(n)] = {'extra_or_missing_diagnostics': presence,
                               'extension_dependency_only': extension_only,
                               'function_count': len(other)}
    result['checks']['sql_compatibility'] = {'v64_v65_exact': True, 'other_voter_differences': differences,
        'table_shape_and_versions_source': 'compare-node65-compat-r509',
        'limitation': 'extension ownership differs; this is not a general upgrade or ABI certification'}
    save()


def check_runtime():
    """Check the six postmasters still map the verified private/voter builds."""
    target = pathlib.Path('/work/pg-install-r506-legacy')
    voters = pathlib.Path('/work/pg-install')
    installed64 = pathlib.Path('/work/pg-install-r458-legacy')
    digest = lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
    postgres_sha = digest(target / 'bin/postgres')
    records = {}
    for node, _ in ALL_NODES:
        install = target if node == 65 else installed64 if node == 64 else voters
        pid = (ROOT / f'node{node}/postmaster.pid').read_text().splitlines()[0]
        proc = pathlib.Path('/proc') / pid
        assert digest(proc / 'exe') == postgres_sha, (node, 'postgres executable')
        lines = (proc / 'maps').read_text().splitlines()
        for name, expected in package['libraries'].items():
            path = install / 'lib/postgresql' / name
            mapped = [line.split() for line in lines if line.endswith(str(path))]
            assert mapped and all(int(row[4]) == path.stat().st_ino for row in mapped), (node, name)
            assert digest(path) == expected, (node, name, 'SHA mismatch')
        records[str(node)] = {'pid': pid, 'install': str(install)}
    result['checks']['runtime_mapping'] = {'nodes': records, 'postgres_sha256': postgres_sha,
                                           'library_sha256': package['libraries']}
    save()


def observe(label, identity, expected_voters, target_must_be_active):
    nodes = {}
    for node, port in (ALL_NODES if target_must_be_active else NODES):
        membership, registered = query(port, 'SELECT partdist.pg_raft_membership_status(0),'
            'partdist.pg_raft_registered_node_identity(65)')[0]
        pending = query(port, 'SELECT (SELECT count(*) FROM pg_prepared_xacts),'
            'partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),'
            "current_setting('shardpg.first_shard_coordinator')")[0]
        mapping = query(port, 'SELECT node_id,hostname,port,status,display_name '
            'FROM partdist.node_map WHERE node_id=65 OR port=18765')
        citus = query(port, "SELECT nodename,nodeport,isactive,noderole::text FROM pg_dist_node "
            "WHERE nodeport=18765")
        nodes[str(node)] = {'membership': membership, 'registered65': registered,
                            'pending': pending, 'mapping': mapping, 'citus': citus}
        result['nodes'][label] = nodes
        save()
        assert membership['phase'] == 'stable' and membership['committed_voters'] == expected_voters
        assert not membership['learners'] and pending == (0, 0, 0, 'on')
        assert membership['local_voter'] and membership['last_applied'] >= membership['config_index']
        assert membership['journal_commit_index'] >= membership['config_index']
        if target_must_be_active:
            assert registered['state'] == 'active'
            assert all(registered[k] == identity[k] for k in
                       ('node_id', 'cluster_uuid', 'system_identifier', 'incarnation'))
            assert mapping == [(65, '127.0.0.1', 18765, 'active', 'edge65-retry')]
            assert citus == [('127.0.0.1', 18765, True, 'primary')]
        else:
            assert registered is None and not mapping and not citus
    assert len({(v['membership']['config_index'], v['membership']['config_term'])
                for v in nodes.values()}) == 1, (label, 'membership configuration differs')
    return nodes


try:
    save()
    check_runtime()
    check_live_compatibility()
    prepared = json.loads((ROOT / 'evidence/prepare-node65-r507/result.json').read_text())
    identity = query(18765, 'SELECT partdist.pg_raft_node_identity_status()')[0][0]
    assert identity == prepared['identity'] and identity['state'] == 'not_admitted'
    assert identity['node_id'] == 65
    key = 'add:' + identity['cluster_uuid'] + ':65:' + identity['incarnation']
    result.update({'identity': identity, 'operation_key': key})
    save()
    assert query(18732, 'SELECT count(*) FROM partdist.scale_operation WHERE operation_key=%s', (key,)) == [(0,)]
    assert query(18732, 'SELECT count(*) FROM partdist.node_admission_intent WHERE operation_key=%s', (key,)) == [(0,)]
    before = observe('before', identity, EXPECTED_VOTERS, False)
    leaders = [n for n, value in before.items() if value['membership']['role'] == 'leader']
    assert len(leaders) == 1
    leader_port = dict(NODES)[int(leaders[0])]
    assert query(leader_port, 'SELECT partdist.pg_raft_group_quorum_alive(0)') == [(True,)]
    for node, port in ALL_NODES:
        observed_node, data = query(port, "SELECT current_setting('pg_raft.node_id')::int,"
                                     "current_setting('data_directory')")[0]
        assert observed_node == node and data == str(ROOT / f'node{node}')
    assert os.statvfs(ROOT).f_bavail * os.statvfs(ROOT).f_frsize > 1024 * 1024 * 1024
    assert hashlib.sha256(pathlib.Path('/work/pg-install-r506-legacy/share/postgresql/extension/pg_partdist--1.0.sql').read_bytes()).hexdigest() == package['private_sql_sha256']
    command = ['python3', str(CLI), '--coordinator-host', '127.0.0.1', '--coordinator-port', '18732',
               '--user', 'postgres', '--psql', '/work/pg-install-r506-legacy/bin/psql',
               '--timeout', '2400', '--connect-timeout', '30', 'add-node', '--host', '127.0.0.1',
               '--port', '18765', '--node-name', 'edge65-retry']
    result.update({'command': command, 'request_started': True, 'request_status': 'result_unknown'})
    save()
    # The CLI has one internal deadline for the actual add and pause retries.
    # Its initial preflight and final naming have separately scoped timeouts.
    # Avoid an outer kill that would turn a known in-flight request into an
    # unknown result. If the process exits or is interrupted, inspect key first.
    with (OUT / 'add-first.log').open('x') as log:
        completed = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT,
            env=dict(os.environ, PGPASSFILE=str(ROOT / 'pgpass'), PYTHONDONTWRITEBYTECODE='1',
                     PYTHONUNBUFFERED='1'), check=False)
    result.update({'request_returned': True, 'returncode': completed.returncode,
                   'request_status': 'returned_success' if completed.returncode == 0
                                     else 'nonzero_requires_status_check'})
    save()
    if completed.returncode != 0:
        # The management journal is an observation, not proof of consensus or
        # nonexecution; retain partial results if any node is unreachable.
        result['diagnosis_after_nonzero'] = {}
        for node, port in ALL_NODES:
            try:
                membership, registered = query(port, 'SELECT partdist.pg_raft_membership_status(0),'
                    'partdist.pg_raft_registered_node_identity(65)')[0]
                result['diagnosis_after_nonzero'][str(node)] = {'membership': membership, 'identity': registered}
            except Exception as exc:
                result['diagnosis_after_nonzero'][str(node)] = {'query_error': repr(exc)}
            save()
        try:
            result['operation_status'] = query(18732, 'SELECT partdist.scale_operation_status(%s)', (key,))[0][0]
            result['original_change_ids'] = query(18732,
                'SELECT group_id,change_action,change_id FROM partdist.scale_operation_change WHERE operation_key=%s', (key,))
            result['original_admission_intent'] = query(18732,
                'SELECT identity,hostname,port,stage_id,address_id,activate_id FROM partdist.node_admission_intent WHERE operation_key=%s', (key,))
        except Exception as exc:
            result['operation_observation_error'] = repr(exc)
        save()
    assert completed.returncode == 0, 'inspect original key, changes and membership before retrying'
    observe('after', identity, EXPECTED_VOTERS + [65], True)
    result['operation_status'] = query(18732, 'SELECT partdist.scale_operation_status(%s)', (key,))[0][0]
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()

print(json.dumps({'passed': result.get('passed', False), 'operation_key': key, 'evidence': str(OUT)}))
