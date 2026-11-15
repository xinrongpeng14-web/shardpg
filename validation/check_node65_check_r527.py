#!/usr/bin/env python3
"""Run one reviewed shardpgctl add-node --check against fixture node65.

This script never invokes add, migration, or cleanup SQL.  Before starting,
it checks r526 completed, confirms the same six PostgreSQL process identities
and the original admission intent, and rejects concurrent admission processes
or active backend admission calls.  This is a momentary observation, not a
cross-process lock.  ShardPG preflight may trigger normal Raft recovery and
file writes; it is not guaranteed to be physically read-only.  A zero exit
code is preflight success only, not evidence that node65 joined the cluster.
Do not print or read the password file contents.
"""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import time
import traceback

import psycopg2

ROOT = Path('/work/scale-e2e-v8')
OUT = ROOT / 'evidence/check-node65-cli-r527'
CLI = Path('/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py')
NODES = ((1, 18732), (2, 18733), (3, 18734), (47, 18747), (64, 18764), (65, 18765))
R526 = ROOT / 'evidence/sql-contract-catalog-r526/result.json'
STATE_R526 = ROOT / 'evidence/observe-node65-state-r526/result.json'
R520 = ROOT / 'evidence/resume-node65-original-r520/result.json'
R509 = ROOT / 'evidence/compare-node65-compat-r509/result.json'

parser = argparse.ArgumentParser(description='One reviewable preflight only; does not admit node65')
parser.add_argument('--reviewed-cli-sha256', required=True)
args = parser.parse_args()
assert re.fullmatch(r'[0-9a-f]{64}', args.reviewed_cli_sha256)
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert CLI.is_file() and hashlib.sha256(CLI.read_bytes()).hexdigest() == args.reviewed_cli_sha256

# Never overwrite a prior attempt, including one that stopped during preflight.
OUT.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'reviewed_cli_sha256': args.reviewed_cli_sha256,
          'check_started': False, 'check_returned': False, 'nodes': {}}


def save():
    tmp = OUT / 'result.tmp'
    with tmp.open('w') as f:
        json.dump(result, f, ensure_ascii=False, indent=2, default=str)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, OUT / 'result.json')


def concurrent_processes():
    """Inspect process command lines without retaining or printing argument contents."""
    matches = []
    inaccessible = []
    scripts = (b'/check_sql_contract_live.py', b'/admit_node65_r511.py',
               b'/resume_node65_original_r515.py', b'/resume_node65_original_r518.py',
               b'/resume_node65_original_r520.py', b'/check_node65_check_r527.py')
    for p in Path('/proc').iterdir():
        if not p.name.isdigit() or int(p.name) == os.getpid():
            continue
        try:
            values = (p / 'cmdline').read_bytes().split(b'\0')
        except (FileNotFoundError, ProcessLookupError):
            continue
        except PermissionError:
            # Unknown same-user processes cannot safely be discounted.
            try:
                if p.stat().st_uid == os.geteuid():
                    inaccessible.append(int(p.name))
            except (FileNotFoundError, ProcessLookupError):
                pass
            continue
        if any(arg.endswith(scripts) for arg in values):
            matches.append({'pid': int(p.name), 'kind': 'fixture_admission_or_catalog_check'})
        elif (any(arg.endswith(b'/shardpgctl.py') for arg in values) and
              b'add-node' in values):
            matches.append({'pid': int(p.name), 'kind': 'shardpgctl_add_or_precheck'})
        elif (any(arg.endswith(b'/psql') for arg in values) and
              any(b'shardpg.add_node(' in arg.lower() for arg in values)):
            matches.append({'pid': int(p.name), 'kind': 'psql_admission'})
    if inaccessible or matches:
        raise RuntimeError(f'concurrent or uninspectable same-user process: {matches}; '
                           f'uninspectable_pids={inaccessible}')


def inspect_node(node, port, known, operation_key):
    with contextlib.closing(psycopg2.connect(
            host='127.0.0.1', port=port, user='postgres', dbname='postgres',
            passfile=str(ROOT / 'pgpass'), connect_timeout=15,
            options='-c statement_timeout=30000 -c lock_timeout=2000',
            application_name='r527-precheck-guard')) as conn:
        conn.set_session(readonly=True, autocommit=True)
        with conn.cursor() as cur:
            cur.execute("SELECT current_setting('pg_raft.node_id')::int,"
                        "current_setting('data_directory'),(pg_catalog.pg_control_system()).system_identifier::text")
            nid, data, system_identifier = cur.fetchone()
            expected = known['nodes'][str(node)]['identity']
            if (nid, data, system_identifier) != (node, str(ROOT / f'node{node}'), expected['system_identifier']):
                raise RuntimeError(f'node {node} endpoint or database identity differs from r509')
            # Return PIDs and categorical reasons only; don't retain arbitrary
            # pg_stat_activity SQL text or connection parameters.
            cur.execute("""SELECT pid, application_name FROM pg_catalog.pg_stat_activity
                WHERE pid <> pg_backend_pid() AND state = 'active' AND
                 (query ILIKE '%%shardpg.add_node(%%' OR query ILIKE '%%partdist.node_admission_request(%%'
                  OR strpos(query, %s) > 0)""", (operation_key,))
            active = cur.fetchall()
            if active:
                raise RuntimeError(f'node {node} has active matching admission backend PIDs: '
                                   f'{[entry[0] for entry in active]}')
            return {'node_id': nid, 'data_directory': data,
                    'system_identifier': system_identifier, 'matching_active_backends': 0}


def inspect_intent(operation_key, expected):
    with contextlib.closing(psycopg2.connect(
            host='127.0.0.1', port=18732, user='postgres', dbname='postgres',
            passfile=str(ROOT / 'pgpass'), connect_timeout=15,
            options='-c statement_timeout=30000 -c lock_timeout=2000',
            application_name='r527-intent-guard')) as conn:
        conn.set_session(readonly=True, autocommit=True)
        with conn.cursor() as cur:
            cur.execute('SELECT identity,hostname,port,stage_id::text,address_id::text,activate_id::text '
                        'FROM partdist.node_admission_intent WHERE operation_key=%s', (operation_key,))
            rows = cur.fetchall()
            if len(rows) != 1 or list(rows[0]) != expected:
                raise RuntimeError('original admission identity or request UUID differs from r520')
            return list(rows[0])


try:
    save()
    catalog = json.loads(R526.read_text())
    observed = json.loads(STATE_R526.read_text())
    prior = json.loads(R520.read_text())
    known = json.loads(R509.read_text())
    if not catalog.get('passed') or not catalog.get('finished') or set(catalog.get('nodes', {})) != {str(n) for n, _ in NODES}:
        raise RuntimeError('r526 did not complete successfully for all six nodes')
    if (not observed.get('complete') or not observed.get('all_queries_succeeded') or
            not observed.get('finished') or set(observed.get('nodes', {})) != {str(n) for n, _ in NODES}):
        raise RuntimeError('r526 node state observation did not complete successfully for all six nodes')
    if not prior.get('finished') or not prior.get('request_started') or not prior.get('request_returned'):
        raise RuntimeError('original r520 request result has not completed')
    operation_key = prior['operation_key']
    original_intent = prior['original_intent']
    if operation_key != ('add:' + prior['identity']['cluster_uuid'] + ':65:' + prior['identity']['incarnation']):
        raise RuntimeError('original node65 operation key does not match its identity')
    result['original_operation_key'] = operation_key
    result['r526_evidence_sha256'] = hashlib.sha256(R526.read_bytes()).hexdigest()
    concurrent_processes()
    for node, port in NODES:
        result['nodes'][str(node)] = inspect_node(node, port, known, operation_key)
        save()
    result['original_intent'] = inspect_intent(operation_key, original_intent)
    concurrent_processes()
    if hashlib.sha256(CLI.read_bytes()).hexdigest() != args.reviewed_cli_sha256:
        raise RuntimeError('CLI source changed after its review; no check was issued')
    command = ['python3', str(CLI), '--coordinator-host', '127.0.0.1', '--coordinator-port', '18732',
        '--user', 'postgres', '--psql', '/work/pg-install-r506-legacy/bin/psql', '--timeout', '300',
        '--connect-timeout', '20', 'add-node', '--host', '127.0.0.1', '--port', '18765',
        '--node-name', 'edge65-retry', '--check']
    assert command[-1] == '--check' and command.count('add-node') == 1
    result.update({'command': command, 'check_started': True})
    save()
    with (OUT / 'check.log').open('x') as log:
        proc = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT,
            env=dict(os.environ, PGPASSFILE=str(ROOT / 'pgpass'), PYTHONDONTWRITEBYTECODE='1',
                     PYTHONUNBUFFERED='1'))
        result['cli_pid'] = proc.pid
        save()
        code = proc.wait()
    result.update({'check_returned': True, 'returncode': code, 'passed': code == 0})
    if code:
        lines = (OUT / 'check.log').read_text(errors='replace').splitlines()
        result['failure_reason'] = next((line[:1024] for line in lines if line.startswith('错误：')),
                                        f'CLI returned {code}; see check.log for the original output')
except BaseException as exc:
    result['error_type'] = type(exc).__name__
    result['error'] = str(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()

print(json.dumps({'passed': result.get('passed', False), 'returncode': result.get('returncode'),
                  'evidence': str(OUT)}, ensure_ascii=False))
