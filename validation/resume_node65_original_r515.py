#!/usr/bin/env python3
"""Resume node65's original r511 admission at most once, after passive catch-up.

Prepared for review; not executed by its author. Only the specified disposable
fixture is supported. Observation functions may perform normal recovery or
repair projections; they are not guaranteed to be physically read-only.
An interrupted or nonzero CLI invocation has an unknown outcome: preserve its
original operation key and change UUIDs; inspect real consensus before retry.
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
OUT = ROOT / 'evidence/resume-node65-original-r515'
CLI = pathlib.Path('/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py')
VOTERS = ((1, 18732), (2, 18733), (3, 18734), (47, 18747), (64, 18764))
ALL = VOTERS + ((65, 18765),)
OLD = [1, 2, 3, 47, 64]
FIELDS = ('node_id', 'cluster_uuid', 'system_identifier', 'incarnation')
assert os.geteuid() != 0 and socket.gethostname() == '118ac2a4668c'
assert pathlib.Path('/.dockerenv').exists()
assert (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
original = json.loads((ROOT / 'evidence/admit-node65-r511/result.json').read_text())
assert original.get('finished') and original.get('request_started') and original.get('request_returned')
assert original.get('returncode') != 0 and original['request_status'] == 'nonzero_requires_status_check'
assert original['operation_status']['state'] == 'recorded'
assert len(original['original_admission_intent']) == 1
assert original['original_change_ids'] == []
identity = original['identity']
key = original['operation_key']
assert identity['node_id'] == 65
assert key == f"add:{identity['cluster_uuid']}:65:{identity['incarnation']}"
current_cli_sha256 = hashlib.sha256(CLI.read_bytes()).hexdigest()
assert current_cli_sha256 == '5e34a5eed4a07b061316de8220c01cbe42c0b77ea6f47566ede3eac1606ad95a', \
    'CLI changed after the bounded quorum recheck implementation and its component tests'
original_intent = original['original_admission_intent'][0]
assert original_intent[0] == {k: identity[k] for k in FIELDS}
assert original_intent[1:3] == ['127.0.0.1', 18765]
assert len(set(original_intent[3:6])) == 3

# Never reuse evidence for a second invocation, even if no retry was emitted.
OUT.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'operation_key': key,
          'identity': identity, 'original_intent': original_intent,
          'original_cli_sha256': original['cli_sha256'], 'current_cli_sha256': current_cli_sha256,
          'retry_started': False,
          'retry_returned': False, 'request_status': 'not_submitted',
          'wait_observations': []}


def save():
    temp = OUT / 'result.tmp'
    temp.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    temp.replace(OUT / 'result.json')


def query(port, statement, params=None):
    with contextlib.closing(psycopg2.connect(host='127.0.0.1', port=port, user='postgres',
            dbname='postgres', passfile=str(ROOT / 'pgpass'), connect_timeout=8,
            options='-c statement_timeout=20000 -c lock_timeout=2000',
            application_name='r515-observe-original-node65-admission')) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(statement, params)
            return cur.fetchall()


def same_identity(found):
    return isinstance(found, dict) and all(found.get(k) == identity[k] for k in FIELDS)


def original_operation():
    status = query(18732, 'SELECT partdist.scale_operation_status(%s)', (key,))[0][0]
    rows = query(18732, 'SELECT identity,hostname,port,stage_id::text,address_id::text,activate_id::text '
                        'FROM partdist.node_admission_intent WHERE operation_key=%s', (key,))
    change_ids = query(18732, 'SELECT group_id,change_action,change_id::text '
                              'FROM partdist.scale_operation_change WHERE operation_key=%s '
                              'ORDER BY group_id,change_action', (key,))
    assert status['state'] == 'recorded' and status['operation_key'] == key
    assert status['operation']['operation_kind'] == 'add_node' and status['operation']['target_node'] == 65
    assert len(rows) == 1 and list(rows[0]) == original_intent, 'original identity or request UUID changed'
    return {'status': status, 'intent': rows, 'change_ids': change_ids}


def local_observation(node, port):
    row = query(port, "SELECT current_setting('pg_raft.node_id')::integer,"
        "current_setting('data_directory'),partdist.pg_raft_node_identity_status(),"
        "partdist.pg_raft_membership_status(0),partdist.pg_raft_registered_node_identity(65),"
        "(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),"
        "(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")[0]
    node_id, data, local_id, membership, registered, prepared, pending, coord, vacu = row
    assert node_id == node and data == str(ROOT / f'node{node}') and local_id['node_id'] == node
    assert (prepared, pending, coord, vacu) == (0, 0, 0, 'on')
    return {'local_identity': local_id, 'membership': membership, 'registered65': registered}


def voters_snapshot():
    nodes = {str(n): local_observation(n, p) for n, p in VOTERS}
    leaders = []
    for n, _ in VOTERS:
        item = nodes[str(n)]
        m = item['membership']
        assert m['phase'] == 'stable' and m['committed_voters'] == OLD and not m['learners']
        assert m['local_voter'] and item['local_identity']['state'] == 'active'
        assert same_identity(item['registered65']) and item['registered65']['state'] == 'staging'
        if m['role'] == 'leader':
            leaders.append(n)
    assert len(leaders) == 1, ('leader not unique', leaders)
    assert len({(v['membership']['config_index'], v['membership']['config_term'])
                for v in nodes.values()}) == 1, 'old voter configurations disagree'
    leader = leaders[0]
    quorum = query(dict(VOTERS)[leader], 'SELECT partdist.pg_raft_group_quorum_alive(0)')[0][0]
    return nodes, leader, quorum


def wait_until_ready():
    deadline = time.monotonic() + 2400
    while time.monotonic() < deadline:
        nodes, leader, quorum = voters_snapshot()
        target = local_observation(65, 18765)
        assert same_identity(target['local_identity'])
        assert target['local_identity']['genesis'] == identity['genesis']
        assert not target['membership']['local_voter']
        leader_m = nodes[str(leader)]['membership']
        target_m = target['membership']
        sample = {'time': time.time(), 'leader': leader, 'quorum': quorum,
                  'leader_membership': leader_m, 'target': target}
        result['wait_observations'].append(sample)
        save()
        caught_up = (target_m['phase'] == 'stable' and target_m['committed_voters'] == OLD
            and target_m['config_index'] == leader_m['config_index']
            and target_m['config_term'] == leader_m['config_term']
            and target_m['journal_commit_index'] >= leader_m['journal_commit_index']
            and target_m['last_applied'] >= leader_m['journal_commit_index'])
        if quorum is True and caught_up:
            result['before'] = {'voters': nodes, 'target': target, 'leader': leader, 'quorum': quorum}
            save()
            return
        time.sleep(min(20, max(0, deadline - time.monotonic())))
    raise TimeoutError('target did not catch up with a currently healthy control quorum; retry was not sent')


def final_observation():
    all_nodes = {str(n): local_observation(n, p) for n, p in ALL}
    for node, item in all_nodes.items():
        m = item['membership']
        assert m['phase'] == 'stable' and m['committed_voters'] == OLD + [65] and not m['learners']
        assert m['local_voter'] and m['last_applied'] >= m['config_index']
        assert m['journal_commit_index'] >= m['config_index']
        assert same_identity(item['registered65']) and item['registered65']['state'] == 'active'
        port = dict(ALL)[int(node)]
        mapping = query(port, 'SELECT node_id,hostname,port,status,display_name FROM partdist.node_map '
                              'WHERE node_id=65 OR port=18765')
        citus = query(port, "SELECT nodename,nodeport,isactive,noderole::text FROM pg_dist_node WHERE nodeport=18765")
        item.update({'mapping': mapping, 'citus': citus})
        result['after_nodes'] = all_nodes
        save()
        assert mapping == [(65, '127.0.0.1', 18765, 'active', 'edge65-retry')]
        assert citus == [('127.0.0.1', 18765, True, 'primary')]
    assert len({(v['membership']['config_index'], v['membership']['config_term'])
                for v in all_nodes.values()}) == 1
    assert same_identity(all_nodes['65']['local_identity'])
    assert all_nodes['65']['local_identity']['state'] == 'active'


try:
    save()
    result['operation_before_wait'] = original_operation()
    assert result['operation_before_wait']['change_ids'] == [], 'unexpected in-flight membership change'
    save()
    wait_until_ready()
    # Fresh checks after waiting: a management journal record alone cannot prove
    # that membership or the latest quorum is safe to modify.
    result['operation_before_retry'] = original_operation()
    assert result['operation_before_retry']['change_ids'] == [], 'unexpected concurrent membership change'
    nodes, leader, quorum = voters_snapshot()
    target = local_observation(65, 18765)
    leader_m, target_m = nodes[str(leader)]['membership'], target['membership']
    assert quorum is True and not target_m['local_voter'] and same_identity(target['local_identity'])
    assert target_m['phase'] == 'stable' and target_m['committed_voters'] == OLD
    assert (target_m['config_index'], target_m['config_term']) == (leader_m['config_index'], leader_m['config_term'])
    assert target_m['journal_commit_index'] >= leader_m['journal_commit_index']
    assert target_m['last_applied'] >= leader_m['journal_commit_index']
    command = original['command']
    assert command[-7:] == ['add-node', '--host', '127.0.0.1', '--port', '18765', '--node-name', 'edge65-retry']
    result.update({'before_retry_fresh': {'voters': nodes, 'target': target, 'leader': leader, 'quorum': quorum},
                   'command': command, 'retry_started': True, 'request_status': 'result_unknown'})
    save()
    with (OUT / 'add-resume.log').open('x') as log:
        proc = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=False,
            env=dict(os.environ, PGPASSFILE=str(ROOT / 'pgpass'), PYTHONDONTWRITEBYTECODE='1',
                     PYTHONUNBUFFERED='1'))
    result.update({'retry_returned': True, 'returncode': proc.returncode,
                   'request_status': 'returned_success' if proc.returncode == 0
                                     else 'nonzero_requires_status_check'})
    save()
    # Regardless of the return, preserve the original journal and change IDs.
    # Never issue a second request from this script.
    try:
        result['operation_after_retry'] = original_operation()
    except Exception as exc:
        result['operation_after_retry_error'] = repr(exc)
    save()
    result['after_retry_snapshot'] = {}
    for node, port in ALL:
        try:
            result['after_retry_snapshot'][str(node)] = local_observation(node, port)
        except Exception as exc:
            result['after_retry_snapshot'][str(node)] = {'observation_error': repr(exc)}
        save()
    assert proc.returncode == 0, 'same-key retry returned nonzero; inspect actual state before any further request'
    final_observation()
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()

print(json.dumps({'passed': result.get('passed', False), 'operation_key': key, 'evidence': str(OUT)}))
