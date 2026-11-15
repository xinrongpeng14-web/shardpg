"""Add the already prepared new node to the isolated r551 cluster using shardpgctl.

This tests only normal node preparation and admission. It does not prove
replica migration, source cleanup, shrinking, or fault recovery.
"""
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import time
import traceback

import psycopg2

root = Path('/work/scale-e2e-v8')
work = root / 'normal-fresh-r551'
out = root / 'evidence/normal-fresh-add-resume-r563'
runtime = root / 'runtime-self-genesis-r554'
data = work / 'node79'
node_id, port = 79, 19079
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
base = json.loads((root / 'evidence/resume-fresh-bootstrap-r555/result.json').read_text())
assert base['passed'] is True and work.is_dir() and runtime.is_dir()
assert data.is_dir() and not data.is_symlink() and not out.exists()
out.mkdir(exist_ok=False)
password_file, passfile = work / 'node79-password', work / 'pgpass-r552'
assert json.loads((root / 'evidence/configure-fresh-auth-resume-r559/result.json').read_text())['passed'] is True
previous = json.loads((root / 'evidence/normal-fresh-add-r552/result.json').read_text())
assert previous['passed'] is False and previous['steps'][0]['returncode'] == 1
retry = json.loads((root / 'evidence/normal-fresh-add-resume-r558/result.json').read_text())
assert retry['passed'] is False and len(retry['steps']) == 1 and retry['steps'][0]['returncode'] == 1
prepared_previous = json.loads((root / 'evidence/normal-fresh-add-resume-r561/result.json').read_text())
assert prepared_previous['passed'] is False and [x['label'] for x in prepared_previous['steps']] == ['prepare','prepare_repeat','add_check']
assert [x['returncode'] for x in prepared_previous['steps']] == [0,0,1]
assert json.loads((root / 'evidence/tune-fresh-election-r562/result.json').read_text())['passed'] is True
assert 'Leader' in (root / 'evidence/normal-fresh-add-resume-r558/prepare.log').read_text()
for path in (password_file, passfile):
    assert path.is_file() and not path.is_symlink() and path.stat().st_mode & 0o777 == 0o600
env = dict(os.environ, PGPASSFILE=str(passfile), PYTHONDONTWRITEBYTECODE='1')
cli = ['python3', '/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py',
       '--coordinator-host', '127.0.0.1', '--coordinator-port', '19071',
       '--user', 'postgres', '--psql', str(runtime / 'bin/psql'), '--timeout', '1800',
       '--connect-timeout', '30']
prepare = ['prepare-node', '--host', '127.0.0.1', '--port', str(port), '--node-id', str(node_id),
           '--node-name', 'edge79', '--data-dir', str(data), '--pg-bin', str(runtime / 'bin'),
           '--password-file', str(password_file), '--allow-cidr', '127.0.0.1/32',
           '--listen-address', '127.0.0.1', '--tso-host', '127.0.0.1', '--tso-port', '19071',
           '--max-prepared-transactions', '100', '--max-worker-processes', '32', '--max-groups', '256']
assert cli + prepare == previous['steps'][0]['command'] == retry['steps'][0]['command']
add = ['add-node', '--host', '127.0.0.1', '--port', str(port), '--node-name', 'edge79']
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
        proc = subprocess.run(cli + args, text=True, stdout=log, stderr=subprocess.STDOUT,
                              timeout=timeout, check=False, env=env)
    step.update({'returncode': proc.returncode, 'finished': time.time(), 'outcome': 'returned'})
    save()
    if proc.returncode:
        raise RuntimeError(label + ' failed; inspect retained product output')
    return (out / (label + '.log')).read_text()

def query(endpoint_port, statement, args=()):
    conn = psycopg2.connect(host='127.0.0.1', port=endpoint_port, user='postgres', dbname='postgres',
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
    before = query(port, 'SELECT partdist.pg_raft_node_identity_status()')[0][0]
    assert before == prepared_previous['identity_before'] and before['state'] == 'not_admitted'
    result['identity_before'] = before
    save()
    run('add_check', add + ['--check'])
    run('add', add)
    run('add_repeat', add)
    nodes = {1: 19071, 2: 19072, 3: 19073, node_id: port}
    result['memberships'] = {node: query(p, 'SELECT partdist.pg_raft_membership_status(0)')[0][0]
                             for node, p in nodes.items()}
    result['identities'] = {node: query(p, 'SELECT partdist.pg_raft_registered_node_identity(%s)', (node_id,))[0][0]
                            for node, p in nodes.items()}
    result['vacuum_state'] = {node: query(p, "SELECT current_setting('shardpg.first_shard_coordinator'),"
        '(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),'
        '(SELECT count(*) FROM partdist.dtx_coord_tx)')[0] for node, p in nodes.items()}
    result['coordinator_metadata'] = query(19071,
        'SELECT (SELECT count(*) FROM partdist.node_map WHERE node_id=%s AND hostname=%s AND port=%s AND status=%s),'
        '(SELECT count(*) FROM pg_dist_node WHERE nodename=%s AND nodeport=%s)',
        (node_id, '127.0.0.1', port, 'active', '127.0.0.1', port))[0]
    save()
    expected = [1, 2, 3, node_id]
    for node, membership in result['memberships'].items():
        assert membership['phase'] == 'stable' and membership['committed_voters'] == expected, (node, membership)
    assert all(identity['state'] == 'active' for identity in result['identities'].values())
    assert all(tuple(state) == ('on', 0, 0, 0) for state in result['vacuum_state'].values())
    assert tuple(result['coordinator_metadata']) == (1, 1)
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'evidence': str(out)}))
