#!/usr/bin/env python3
"""REVIEW BEFORE RUNNING: resume the original node65 admission with one CLI invocation.

Only the previously authorized disposable fixture is supported.  The first
loop samples node65 alone, at most once per 90 seconds, until the known 931
prefix is applied.  Then all identities, the original request UUIDs, the live
configuration and quorum are revalidated against the *current* leader.  This
does not establish binary/upgrade compatibility or eliminate races: the CLI
and server must repeat their own safety checks.

Status functions can perform ordinary recovery/repair and are not physically
read-only.  A started invocation, timeout, signal, lost connection or nonzero
exit may have changed remote state: preserve the original key and inspect the
actual consensus/intent before doing anything else.  Never initialize a node,
make a second request, or change a running node's configuration here.  One CLI invocation may itself
perform bounded same-key retries for a verified safe pause; record its log.
"""
import contextlib
import hashlib
import json
import os
import pathlib
import argparse
import re
import socket
import subprocess
import time
import traceback

import psycopg2

ROOT = pathlib.Path('/work/scale-e2e-v8')
OUT = ROOT / 'evidence/resume-node65-original-r520'
CLI = pathlib.Path('/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py')
VOTERS = ((1, 18732), (2, 18733), (3, 18734), (47, 18747), (64, 18764))
ALL = VOTERS + ((65, 18765),)
OLD = [1, 2, 3, 47, 64]
FIELDS = ('node_id', 'cluster_uuid', 'system_identifier', 'incarnation')
CONFIG_FIELDS = ('group_id', 'cluster_uuid', 'generation', 'phase',
                 'config_index', 'config_term', 'committed_voters',
                 'committed_new_voters', 'effective_old_voters',
                 'effective_new_voters', 'learners', 'effective_learners')
POLL_INTERVAL = 90
WAIT_BUDGET = 3600
KNOWN_PREFIX = 931
parser = argparse.ArgumentParser(description='Run one reviewed CLI invocation for the original node65 admission')
parser.add_argument('--reviewed-cli-sha256', required=True, help='full lowercase SHA-256 of the independently reviewed next CLI version')
args = parser.parse_args()
assert re.fullmatch(r'[0-9a-f]{64}', args.reviewed_cli_sha256), 'provide a full lowercase reviewed SHA-256'

assert os.geteuid() != 0 and socket.gethostname() == '118ac2a4668c'
assert pathlib.Path('/.dockerenv').exists()
assert (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
original = json.loads((ROOT / 'evidence/admit-node65-r511/result.json').read_text())
previous = json.loads((ROOT / 'evidence/resume-node65-original-r518/result.json').read_text())
previous_log = (ROOT / 'evidence/resume-node65-original-r518/add-resume.log').read_text()
catalog = json.loads((ROOT / 'evidence/compare-node65-compat-r509/result.json').read_text())
assert original.get('finished') and original.get('request_started') and original.get('request_returned')
assert original.get('returncode') != 0 and original['request_status'] == 'nonzero_requires_status_check'
assert original['operation_status']['state'] == 'recorded'
assert len(original['original_admission_intent']) == 1 and original['original_change_ids'] == []
assert previous.get('finished') and previous['retry_started'] and previous['retry_returned']
assert previous['returncode'] == 1 and previous['request_status'] == 'nonzero_requires_status_check'
assert '阶段 control_quorum' in previous_log and '正在请求服务端扩容' not in previous_log
assert '本次原操作键：' not in previous_log, 'r518 may have submitted add SQL; inspect original request first'
assert previous.get('after_retry') and len(previous['after_retry']) == 6
identity = original['identity']
key = original['operation_key']
intent = original['original_admission_intent'][0]
assert identity['node_id'] == 65 and previous['identity'] == identity
assert key == previous['operation_key'] == f"add:{identity['cluster_uuid']}:65:{identity['incarnation']}"
assert intent == previous['original_intent']
assert intent[0] == {k: identity[k] for k in FIELDS}
assert intent[1:3] == ['127.0.0.1', 18765] and len(set(intent[3:6])) == 3
assert set(catalog['nodes']) == {str(n) for n, _ in ALL}
current_sha = hashlib.sha256(CLI.read_bytes()).hexdigest()
assert current_sha == args.reviewed_cli_sha256, 'source differs from independently reviewed SHA'
assert current_sha != previous['cli_sha256'], 'r520 requires the next reviewed CLI version, not the failed r518 version'
command = original['command']
expected_command = ['python3', str(CLI), '--coordinator-host', '127.0.0.1', '--coordinator-port', '18732',
    '--user', 'postgres', '--psql', '/work/pg-install-r506-legacy/bin/psql', '--timeout', '2400',
    '--connect-timeout', '30', 'add-node', '--host', '127.0.0.1', '--port', '18765',
    '--node-name', 'edge65-retry']
assert command == expected_command

# The former scripts must not still be executing.  No process is signalled.
for proc in pathlib.Path('/proc').iterdir():
    if not proc.name.isdigit() or int(proc.name) == os.getpid():
        continue
    try:
        proc_args = (proc / 'cmdline').read_bytes().split(b'\0')
    except (FileNotFoundError, PermissionError, ProcessLookupError):
        continue
    assert not any(a.endswith((b'/admit_node65_r511.py', b'/resume_node65_original_r515.py',
                               b'/resume_node65_original_r518.py', b'/resume_node65_original_r520.py')) for a in proc_args), \
        f'other admission observer is active, PID={proc.name}'

# Exclusive creation means rerunning this script cannot reuse a request record.
OUT.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'operation_key': key,
          'identity': identity, 'original_intent': intent, 'reviewed_cli_sha256': args.reviewed_cli_sha256,
          'cli_sha256': current_sha, 'invocation_limit': 1,
          'internal_retries': 'CLI may perform bounded same-key retries after confirmed safe pause',
          'request_started': False, 'request_returned': False, 'retry_started': False, 'retry_returned': False,
          'request_status': 'not_submitted', 'wait_observations': []}


def save():
    tmp = OUT / 'result.tmp'
    with tmp.open('w') as f:
        json.dump(result, f, ensure_ascii=False, indent=2, default=str)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, OUT / 'result.json')
    fd = os.open(OUT, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def query(port, statement, params=None):
    with contextlib.closing(psycopg2.connect(host='127.0.0.1', port=port,
            user='postgres', dbname='postgres', passfile=str(ROOT / 'pgpass'),
            connect_timeout=8, options='-c statement_timeout=20000 -c lock_timeout=2000',
            application_name='r520-original-node65-admission')) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(statement, params)
            return cur.fetchall()


def same_identity(left, right):
    return isinstance(left, dict) and isinstance(right, dict) and all(left.get(k) == right.get(k) for k in FIELDS)


def local_observation(node, port):
    row = query(port, "SELECT current_setting('pg_raft.node_id')::integer,"
        "current_setting('data_directory'),partdist.pg_raft_node_identity_status(),"
        "partdist.pg_raft_membership_status(0),partdist.pg_raft_registered_node_identity(65),"
        "(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),"
        "(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")[0]
    node_id, data, local_id, membership, registered, prepared, pending, coord, vacu = row
    expected = catalog['nodes'][str(node)]['identity']
    assert node_id == node and data == str(ROOT / f'node{node}')
    assert same_identity(local_id, expected) and local_id['genesis'] == expected['genesis']
    assert (prepared, pending, coord, vacu) == (0, 0, 0, 'on')
    return {'local_identity': local_id, 'membership': membership, 'registered65': registered}


def original_operation():
    status = query(18732, 'SELECT partdist.scale_operation_status(%s)', (key,))[0][0]
    rows = query(18732, 'SELECT identity,hostname,port,stage_id::text,address_id::text,activate_id::text '
                        'FROM partdist.node_admission_intent WHERE operation_key=%s', (key,))
    changes = query(18732, 'SELECT group_id,change_action,change_id::text '
                           'FROM partdist.scale_operation_change WHERE operation_key=%s '
                           'ORDER BY group_id,change_action', (key,))
    assert status['state'] == 'recorded' and status['operation_key'] == key
    assert status['operation']['operation_kind'] == 'add_node' and status['operation']['target_node'] == 65
    assert len(rows) == 1 and list(rows[0]) == intent, 'original identity or request UUID changed'
    assert changes == [], 'membership request exists: stop and inspect instead of assuming no change'
    return {'status': status, 'intent': rows, 'change_ids': changes}


def wait_prefix():
    deadline = time.monotonic() + WAIT_BUDGET
    while time.monotonic() < deadline:
        # Only one target query in this loop. Do not poll all voters while the
        # known 931 prefix is still missing.
        nid, data, membership = query(18765, "SELECT current_setting('pg_raft.node_id')::int,"
            "current_setting('data_directory'),partdist.pg_raft_membership_status(0)")[0]
        assert nid == 65 and data == str(ROOT / 'node65')
        assert membership['local_node'] == 65 and membership['local_voter'] is False
        sample = {'time': time.time(), 'membership': membership}
        result['wait_observations'].append(sample)
        save()
        if membership['journal_commit_index'] >= KNOWN_PREFIX and membership['last_applied'] >= KNOWN_PREFIX:
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(POLL_INTERVAL, remaining))
    raise TimeoutError('known control prefix not applied; no CLI request was sent')


def config_equal(a, b):
    return all(k in a and k in b and a[k] == b[k] for k in CONFIG_FIELDS)


def verify_before_retry():
    operation = original_operation()
    nodes = {str(n): local_observation(n, port) for n, port in ALL}
    leaders = []
    for node, _ in VOTERS:
        item = nodes[str(node)]
        m = item['membership']
        assert item['local_identity']['state'] == 'active' and m['local_voter'] is True
        assert m['phase'] == 'stable' and m['committed_voters'] == OLD
        assert m['effective_old_voters'] == OLD and not m['committed_new_voters']
        assert not m['effective_new_voters'] and not m['learners'] and not m['effective_learners']
        assert same_identity(item['registered65'], identity) and item['registered65']['state'] == 'staging'
        if m['role'] == 'leader':
            leaders.append(node)
    assert len(leaders) == 1, ('leader count', leaders)
    leader = leaders[0]
    leader_m = nodes[str(leader)]['membership']
    assert all(config_equal(leader_m, nodes[str(n)]['membership']) for n, _ in VOTERS)
    target = nodes['65']
    assert same_identity(target['local_identity'], identity)
    assert target['local_identity']['state'] in ('not_admitted', 'staging')
    assert target['membership']['local_voter'] is False and config_equal(target['membership'], leader_m)
    assert target['membership']['journal_commit_index'] >= leader_m['journal_commit_index']
    assert target['membership']['last_applied'] >= leader_m['journal_commit_index']
    assert query(dict(VOTERS)[leader], 'SELECT partdist.pg_raft_group_quorum_alive(0)') == [(True,)]
    # Re-sample both endpoints and the original operation after the full sweep.
    # These are observations, not an atomic lease or a substitute for server checks.
    fresh_leader = local_observation(leader, dict(VOTERS)[leader])
    fresh_target = local_observation(65, 18765)
    lm, tm = fresh_leader['membership'], fresh_target['membership']
    assert lm['role'] == 'leader' and lm['local_voter'] is True and config_equal(lm, leader_m)
    assert tm['local_voter'] is False and config_equal(tm, lm)
    assert tm['journal_commit_index'] >= lm['journal_commit_index'] and tm['last_applied'] >= lm['journal_commit_index']
    assert same_identity(fresh_target['local_identity'], identity)
    assert query(dict(VOTERS)[leader], 'SELECT partdist.pg_raft_group_quorum_alive(0)') == [(True,)]
    operation_fresh = original_operation()
    return {'operation': operation, 'operation_fresh': operation_fresh, 'voters_and_target': nodes,
            'leader': leader, 'fresh_leader': fresh_leader, 'fresh_target': fresh_target}


def observe_after():
    observed = {}
    for node, port in ALL:
        try:
            item = local_observation(node, port)
            item['mapping'] = query(port, 'SELECT node_id,hostname,port,status,display_name FROM partdist.node_map '
                                         'WHERE node_id=65 OR port=18765')
            item['citus'] = query(port, "SELECT nodename,nodeport,isactive,noderole::text FROM pg_dist_node WHERE nodeport=18765")
            observed[str(node)] = item
        except Exception as exc:
            observed[str(node)] = {'observation_error': repr(exc)}
        result['after_retry'] = observed
        save()
    try:
        result['operation_after_retry'] = query(18732, 'SELECT partdist.scale_operation_status(%s)', (key,))[0][0]
        result['intent_after_retry'] = query(18732,
            'SELECT identity,hostname,port,stage_id::text,address_id::text,activate_id::text '
            'FROM partdist.node_admission_intent WHERE operation_key=%s', (key,))
        result['change_ids_after_retry'] = query(18732,
            'SELECT group_id,change_action,change_id::text FROM partdist.scale_operation_change '
            'WHERE operation_key=%s ORDER BY group_id,change_action', (key,))
    except Exception as exc:
        result['operation_after_retry_error'] = repr(exc)
    save()
    return observed


try:
    save()
    wait_prefix()
    result['before_retry'] = verify_before_retry()
    # Source may have changed during the long wait: do not run unreviewed code.
    assert hashlib.sha256(CLI.read_bytes()).hexdigest() == current_sha
    result.update({'command': command, 'request_started': True, 'retry_started': True, 'request_status': 'result_unknown'})
    save()  # durable before subprocess creation; never assume an absent reply means no request
    with (OUT / 'add-resume.log').open('x') as log:
        proc = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT,
            env=dict(os.environ, PGPASSFILE=str(ROOT / 'pgpass'), PYTHONDONTWRITEBYTECODE='1',
                     PYTHONUNBUFFERED='1'))
        result['cli_pid'] = proc.pid
        save()
        returncode = proc.wait()  # No outer kill: a request may already have committed.
    result.update({'request_returned': True, 'retry_returned': True, 'returncode': returncode,
                   'request_status': 'returned_success_needs_verification' if returncode == 0
                                     else 'nonzero_requires_status_check'})
    save()
    nodes = observe_after()
    assert returncode == 0, 'nonzero result: inspect original key and consensus before any retry'
    assert len(result.get('intent_after_retry', [])) == 1
    assert list(result['intent_after_retry'][0]) == intent, 'original request UUID changed'
    base = nodes['1']['membership']
    for node, _ in ALL:
        item = nodes[str(node)]
        m = item['membership']
        assert config_equal(base, m) and m['phase'] == 'stable' and m['committed_voters'] == OLD + [65]
        assert m['local_voter'] and m['last_applied'] >= m['config_index']
        assert m['journal_commit_index'] >= m['config_index']
        assert same_identity(item['registered65'], identity) and item['registered65']['state'] == 'active'
        assert item['mapping'] == [(65, '127.0.0.1', 18765, 'active', 'edge65-retry')]
        assert item['citus'] == [('127.0.0.1', 18765, True, 'primary')]
    assert nodes['65']['local_identity']['state'] == 'active'
    result.update({'passed': True, 'request_status': 'returned_success_verified'})
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()

print(json.dumps({'passed': result.get('passed', False), 'operation_key': key, 'evidence': str(OUT)}))
