#!/usr/bin/env python3
"""Run one reviewed shardpgctl add-node --check against fixture node65.

This script never invokes add, migration, or cleanup SQL.  Before starting,
it checks r526 completed, confirms the same six PostgreSQL process identities
and the original admission intent, and rejects concurrent admission processes
or active backend admission calls.  This is a momentary observation, not a
cross-process lock.  ShardPG preflight may trigger normal Raft recovery and
file writes; it is not guaranteed to be physically read-only.  A zero exit
code is preflight success only, not evidence that node65 joined the cluster.
The earlier r527 check returned 0 despite the r528 observed conflicts; r530
diagnosed both with the previous CLI. This test preserves both records and
checks the final revised diagnostics, including the explanation that mismatched
addresses prevent automatic retirement-state convergence. A different result
remains recorded as inconclusive. Do not read password contents.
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
OUT = ROOT / 'evidence/check-node65-cli-r534'
CLI = Path('/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py')
NODES = ((1, 18732), (2, 18733), (3, 18734), (47, 18747), (64, 18764), (65, 18765))
R526 = ROOT / 'evidence/sql-contract-catalog-r526/result.json'
STATE_R526 = ROOT / 'evidence/observe-node65-state-r526/result.json'
R527 = ROOT / 'evidence/check-node65-cli-r527/result.json'
R528 = ROOT / 'evidence/address-inventory-observe-r528/result.json'
R529 = ROOT / 'evidence/address-inventory-tests-r529/result.json'
R530 = ROOT / 'evidence/check-node65-cli-r530/result.json'
R533 = ROOT / 'evidence/address-inventory-tests-r533/result.json'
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
               b'/resume_node65_original_r520.py', b'/check_node65_check_r527.py',
               b'/check_node65_check_r530.py', b'/check_node65_check_r534.py',
               b'/observe_address_inventory_r528.py', b'/run_address_inventory_tests_r529.py',
               b'/run_address_inventory_tests_r531.py', b'/run_address_inventory_tests_r533.py')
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
            application_name='r534-precheck-guard')) as conn:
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
            application_name='r534-intent-guard')) as conn:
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
    old_check = json.loads(R527.read_text())
    inventory = json.loads(R528.read_text())
    old_component = json.loads(R529.read_text())
    prior_check = json.loads(R530.read_text())
    component = json.loads(R533.read_text())
    prior = json.loads(R520.read_text())
    known = json.loads(R509.read_text())
    if not catalog.get('passed') or not catalog.get('finished') or set(catalog.get('nodes', {})) != {str(n) for n, _ in NODES}:
        raise RuntimeError('r526 did not complete successfully for all six nodes')
    if (not observed.get('complete') or not observed.get('all_queries_succeeded') or
            not observed.get('finished') or set(observed.get('nodes', {})) != {str(n) for n, _ in NODES}):
        raise RuntimeError('r526 node state observation did not complete successfully for all six nodes')
    if (not old_check.get('finished') or not old_check.get('check_started') or
            not old_check.get('check_returned') or old_check.get('returncode') != 0 or
            old_check.get('passed') is not True):
        raise RuntimeError('r527 did not record the original false-negative precheck')
    if (not inventory.get('complete') or not inventory.get('finished') or
            set(inventory.get('nodes', {})) != {str(n) for n, _ in NODES}):
        raise RuntimeError('r528 did not collect all six node inventories')
    for node in ('64', '65'):
        data = inventory['nodes'][node]
        identities = [x for x in data['identities'] if x.get('node_id') == 51]
        mappings = [x for x in data['projection'] if x.get('node_id') == 51]
        if (len(identities) != 1 or len(mappings) != 1 or identities[0].get('state') != 'retired' or
                (identities[0].get('hostname'), identities[0].get('port')) != ('127.0.0.1', 18751) or
                (mappings[0].get('hostname'), mappings[0].get('port'), mappings[0].get('status')) !=
                    ('node51', 5432, 'active')):
            raise RuntimeError(f'r528 did not record the expected prior conflict on node {node}')
    if (not prior_check.get('finished') or prior_check.get('check_started') is not True or
            prior_check.get('check_returned') is not True or prior_check.get('returncode') != 1 or
            prior_check.get('verification_passed') is not True or
            prior_check.get('expected_conflicts_observed') != {'node64': True, 'node65': True}):
        raise RuntimeError('r530 did not record both historical conflicts')
    if (not old_component.get('finished') or old_component.get('completed') is not True or
            old_component.get('passed') is not True or
            old_component.get('sha256', {}).get('shardpgctl.py') != prior_check.get('reviewed_cli_sha256')):
        raise RuntimeError('r529 was not the component-tested CLI used by r530')
    if (not component.get('finished') or component.get('completed') is not True or
            component.get('returncode') != 0 or component.get('passed') is not True or
            component.get('sha256', {}).get('shardpgctl.py') != args.reviewed_cli_sha256):
        raise RuntimeError('r533 did not pass against the currently reviewed CLI SHA')
    if args.reviewed_cli_sha256 in (old_check.get('reviewed_cli_sha256'), prior_check.get('reviewed_cli_sha256')):
        raise RuntimeError('reviewed CLI is identical to a previously tested version')
    if not prior.get('finished') or not prior.get('request_started') or not prior.get('request_returned'):
        raise RuntimeError('original r520 request result has not completed')
    operation_key = prior['operation_key']
    original_intent = prior['original_intent']
    if operation_key != ('add:' + prior['identity']['cluster_uuid'] + ':65:' + prior['identity']['incarnation']):
        raise RuntimeError('original node65 operation key does not match its identity')
    result['original_operation_key'] = operation_key
    result['r526_evidence_sha256'] = hashlib.sha256(R526.read_bytes()).hexdigest()
    result['r527_evidence_sha256'] = hashlib.sha256(R527.read_bytes()).hexdigest()
    result['r528_evidence_sha256'] = hashlib.sha256(R528.read_bytes()).hexdigest()
    result['r529_evidence_sha256'] = hashlib.sha256(R529.read_bytes()).hexdigest()
    result['r530_evidence_sha256'] = hashlib.sha256(R530.read_bytes()).hexdigest()
    result['r533_evidence_sha256'] = hashlib.sha256(R533.read_bytes()).hexdigest()
    result['old_false_negative_cli_sha256'] = old_check['reviewed_cli_sha256']
    result['prior_diagnostic_cli_sha256'] = prior_check['reviewed_cli_sha256']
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
    result.update({'check_returned': True, 'returncode': code, 'product_precheck_passed': code == 0})
    lines = (OUT / 'check.log').read_text(errors='replace').splitlines()
    if code:
        result['failure_reason'] = next((line[:1024] for line in lines if line.startswith('错误：')),
                                        f'CLI returned {code}; see check.log for the original output')
    diagnostics = {
        'node64': any('控制组节点 64 (127.0.0.1:18764)' in line and '节点 51' in line and
                      "node_map='node51':5432 status=active" in line and
                      "已提交身份='127.0.0.1':18751 state=retired" in line and
                      '地址不一致会阻止后台自动标记为 down' in line for line in lines),
        'node65': any('目标节点 (127.0.0.1:18765)' in line and '节点 51' in line and
                      "node_map='node51':5432 status=active" in line and
                      "已提交身份='127.0.0.1':18751 state=retired" in line and
                      '地址不一致会阻止后台自动标记为 down' in line for line in lines),
    }
    result['expected_conflicts_observed'] = diagnostics
    result['verification_passed'] = code == 1 and all(diagnostics.values())
    if not result['verification_passed']:
        result['verification_note'] = ('Expected both previously observed conflicts and CLI exit 1; '
            'the outcome may instead reflect a changed state or an earlier preflight failure. '
            'Inspect check.log and current state before drawing conclusions.')
except BaseException as exc:
    result['error_type'] = type(exc).__name__
    result['error'] = str(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()

print(json.dumps({'verification_passed': result.get('verification_passed', False),
                  'product_returncode': result.get('returncode'), 'evidence': str(OUT)}, ensure_ascii=False))
if not result.get('verification_passed'):
    raise SystemExit(1)
