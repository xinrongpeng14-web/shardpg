"""Resume the original r551 address request using the fixed private runtime.

The three PGDATAs belong to r551 and must already be stopped. This retries
the original UUID; it neither reinitializes nodes nor changes peer metadata.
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
out = root / 'evidence/resume-fresh-bootstrap-r555'
runtime = root / 'runtime-self-genesis-r554'
bin_dir = runtime / 'bin'
ports = {1: 19071, 2: 19072, 3: 19073}
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and work.resolve() == work and runtime.resolve() == runtime
assert not os.path.lexists(out)
prior = json.loads((root / 'evidence/normal-fresh-r551/result.json').read_text())
assert prior['passed'] is False and prior['failure_stopped_nodes'] == [3, 2, 1] and not prior.get('stop_errors')
assert 'genesis address must reach the exact certified node identity' in prior['error']
assert json.loads((root / 'evidence/build-self-genesis-r554/result.json').read_text())['passed'] is True
for node, port in ports.items():
    data = work / ('node' + str(node))
    assert data.is_dir() and data.resolve().is_relative_to(work) and not data.is_symlink()
    assert not os.path.lexists(data / 'postmaster.pid')
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', port))
addresses = prior['bootstrap_addresses']
assert all('outcome' in addresses[str(n)] for n in (1, 2))
assert 'outcome' not in addresses['3']
request = addresses['3']['request_id']
out.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'original_request': request,
          'steps': [], 'start_attempted_nodes': [], 'started_nodes': [],
          'failure_stopped_nodes': [], 'passed': False}

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    os.replace(tmp, out / 'result.json')

def run(label, command, timeout=150):
    step = {'label': label, 'command': command, 'started': time.time()}
    result['steps'].append(step)
    save()
    proc = subprocess.run(command, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          timeout=timeout, check=False, env=dict(os.environ, LC_ALL='C'))
    (out / (label + '.log')).write_text(proc.stdout)
    step.update({'returncode': proc.returncode, 'finished': time.time()})
    save()
    if proc.returncode:
        raise RuntimeError(label + ' failed; inspect retained log')

def query(node, statement, args=()):
    conn = psycopg2.connect(host=str(work / 'socket'), port=ports[node], user='postgres',
                            dbname='postgres', connect_timeout=30)
    conn.autocommit = True
    try:
        with conn.cursor() as q:
            q.execute('SET statement_timeout=120000')
            q.execute(statement, args)
            return q.fetchall() if q.description else None
    finally:
        conn.close()

def owned(node):
    data = work / ('node' + str(node))
    lines = (data / 'postmaster.pid').read_text().splitlines()
    assert len(lines) >= 4 and lines[1] == str(data) and int(lines[3]) == ports[node]
    pid = int(lines[0])
    assert pid > 1 and str(data).encode() in Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0')
    return pid

try:
    save()
    for node in (3, 1, 2):
        data = work / ('node' + str(node))
        result['start_attempted_nodes'].append(node)
        save()
        run('start_' + str(node), [str(bin_dir / 'pg_ctl'), '-D', str(data), '-l',
            str(out / ('server_' + str(node) + '.log')), '-w', '-t', '120', 'start'])
        result['started_nodes'].append(node)
        owned(node)
        save()
    deadline = time.monotonic() + 300
    while True:
        states = {node: query(node, 'SELECT state,current_term,leader_node_id,commit_index,last_applied '
                                    'FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
                  for node in ports}
        leaders = [node for node, state in states.items() if state[0] == 'leader']
        if len(leaders) == 1 and all(state[0] in ('leader', 'follower') for state in states.values()):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError('control quorum did not converge: ' + repr(states))
        time.sleep(1)
    leader = leaders[0]
    result['leader_before_retry'] = leader
    result['self_path_exercised'] = leader == 3
    result['states_before_retry'] = states
    result['addresses_before_retry'] = {
        node: query(leader, 'SELECT partdist.pg_raft_registered_node_identity(%s)', (node,))[0][0]
        for node in ports}
    for node in (1, 2):
        item = result['addresses_before_retry'][node]
        assert item['state'] == 'active' and item['hostname'] == '127.0.0.1' and item['port'] == ports[node]
    item = result['addresses_before_retry'][3]
    assert item['state'] == 'active' and (not item['port'] or
           (item['hostname'] == '127.0.0.1' and item['port'] == ports[3]))
    result['retry_started'] = True
    save()
    result['retry_outcome'] = query(leader,
        'SELECT partdist.pg_raft_register_node_address(%s,%s,%s::uuid,%s,%s,%s::uuid)',
        (3, prior['system_identifiers']['3'], prior['incarnations']['3'], '127.0.0.1', ports[3], request))[0][0]
    result['retry_returned'] = True
    save()
    deadline = time.monotonic() + 300
    while True:
        inventories = {node: query(node, 'SELECT partdist.pg_raft_registered_node_identities()')[0][0]
                       for node in ports}
        if all(all(any(item.get('node_id') == expected and item.get('state') == 'active'
                       and item.get('hostname') == '127.0.0.1' and item.get('port') == ports[expected]
                       for item in inventory) for expected in ports)
               for inventory in inventories.values()):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError('bootstrap identity addresses did not converge: ' + repr(inventories))
        time.sleep(1)
    result['inventories'] = inventories
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    if not result['passed']:
        for node in reversed(result['start_attempted_nodes']):
            try:
                owned(node)
                run('failure_stop_' + str(node), [str(bin_dir / 'pg_ctl'), '-D',
                    str(work / ('node' + str(node))), '-m', 'fast', '-w', '-t', '120', 'stop'])
                result['failure_stopped_nodes'].append(node)
            except FileNotFoundError:
                continue
            except BaseException as stop_error:
                result.setdefault('stop_errors', {})[node] = repr(stop_error)
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'self_path_exercised': result.get('self_path_exercised'),
                  'evidence': str(out)}))
