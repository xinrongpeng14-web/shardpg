"""Resume removal of the same empty test node through shardpgctl.

This covers normal empty-node scale-in and idempotence, not a migrated
business replica or a complete migration-and-removal acceptance.
"""
import json
import os
from pathlib import Path
import socket
import subprocess
import time
import traceback

import psycopg2

root = Path('/work/scale-e2e-v8')
work = root / 'normal-fresh-r551'
out = root / 'evidence/normal-empty-remove-resume-r565'
runtime = root / 'runtime-self-genesis-r554'
passfile = work / 'pgpass-r552'
ports = {1: 19071, 2: 19072, 3: 19073, 79: 19079}
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and work.resolve() == work and runtime.resolve() == runtime
assert passfile.is_file() and not os.path.lexists(out)
assert json.loads((root / 'evidence/normal-fresh-add-resume-r563/result.json').read_text())['passed'] is True
previous = json.loads((root / 'evidence/normal-empty-remove-r564/result.json').read_text())
assert previous['passed'] is False and [s['label'] for s in previous['steps']] == ['remove_check','remove']
assert [s['returncode'] for s in previous['steps']] == [0,1]
assert 'identity_retirement' in (root / 'evidence/normal-empty-remove-r564/remove.log').read_text()
out.mkdir(exist_ok=False)
env = dict(os.environ, PGPASSFILE=str(passfile), PYTHONDONTWRITEBYTECODE='1')
cli = ['python3', '/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py',
       '--coordinator-host', '127.0.0.1', '--coordinator-port', '19071',
       '--user', 'postgres', '--psql', str(runtime / 'bin/psql'), '--timeout', '1800',
       '--connect-timeout', '30']
remove = ['remove-node', '--host', '127.0.0.1', '--port', '19079']
result = {'scope': __doc__, 'started': time.time(), 'steps': [], 'passed': False}

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    os.replace(tmp, out / 'result.json')

def run(label, args, timeout=2100):
    step = {'label': label, 'command': cli + args, 'started': time.time(), 'outcome': 'unknown'}
    result['steps'].append(step)
    save()
    with (out / (label + '.log')).open('x') as log:
        proc = subprocess.run(cli + args, stdout=log, stderr=subprocess.STDOUT,
                              timeout=timeout, check=False, env=env)
    step.update({'returncode': proc.returncode, 'finished': time.time(), 'outcome': 'returned'})
    save()
    if proc.returncode:
        raise RuntimeError(label + ' failed; inspect retained product output')

def query(node, statement, args=()):
    conn = psycopg2.connect(host='127.0.0.1', port=ports[node], user='postgres', dbname='postgres',
                            passfile=str(passfile), connect_timeout=30)
    conn.autocommit = True
    try:
        with conn.cursor() as q:
            q.execute('SET statement_timeout=120000')
            q.execute(statement, args)
            return q.fetchall() if q.description else None
    finally:
        conn.close()

try:
    save()
    result['before'] = {node: query(node, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
                        for node in (1, 2, 3)}
    assert all(m['phase'] == 'stable' and m['committed_voters'] == [1, 2, 3]
               for m in result['before'].values())
    result['target_receipt_before'] = query(79, 'SELECT partdist.pg_raft_node_retirement_status()')[0][0]
    assert result['target_receipt_before']['state'] == 'retired'
    assert result['target_receipt_before']['node_id'] == 79
    assert result['target_receipt_before']['removal_request'] == '55935bab-6847-4003-8652-33076505b497'
    result['identity_before'] = query(1, 'SELECT partdist.pg_raft_registered_node_identity(79)')[0][0]
    assert result['identity_before']['state'] == 'active'
    assert result['identity_before']['incarnation'] == result['target_receipt_before']['incarnation']
    assert cli + remove == previous['steps'][1]['command']
    save()
    run('remove', remove)
    run('remove_repeat', remove)
    result['after'] = {node: query(node, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
                       for node in (1, 2, 3)}
    result['identities'] = {node: query(node, 'SELECT partdist.pg_raft_registered_node_identity(79)')[0][0]
                            for node in (1, 2, 3)}
    result['metadata'] = {node: query(node,
        "SELECT (SELECT count(*) FROM partdist.node_map WHERE node_id=79),"
        "(SELECT count(*) FROM pg_dist_node WHERE nodename='127.0.0.1' AND nodeport=19079),"
        "(SELECT count(*) FROM partdist.partition_map WHERE primary_node=79 OR 79=ANY(secondary_nodes)),"
        "(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),"
        "(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")[0]
        for node in (1, 2, 3)}
    result['retired_target'] = query(79, 'SELECT partdist.pg_raft_node_retirement_status()')[0][0]
    save()
    assert all(m['phase'] == 'stable' and m['committed_voters'] == [1, 2, 3]
               for m in result['after'].values())
    assert all(item['state'] == 'retired' for item in result['identities'].values())
    assert all(tuple(row) == (0, 0, 0, 0, 0, 0, 'on') for row in result['metadata'].values())
    assert result['retired_target'] is not None
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'evidence': str(out)}))
