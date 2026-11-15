"""Initialize a new isolated three-node base cluster for normal-flow tests.

This prepares a clean private FGI test cluster. It does not demonstrate expansion,
replica migration, shrinking, or recovery. It never touches existing PGDATAs.
"""
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import time
import traceback
import uuid

import psycopg2

root = Path('/work/scale-e2e-v8')
work = root / 'normal-fgi-r606'
out = root / 'evidence/normal-fgi-r606'
runtime = root / 'runtime-fgi-private-r601'
bin_dir = runtime / 'bin'
ports = {1: 19131, 2: 19132, 3: 19133}
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and not os.path.lexists(work) and not os.path.lexists(out)
assert json.loads((root / 'evidence/build-fgi-private-r601/result.json').read_text())['passed'] is True
assert runtime.resolve() == runtime and bin_dir.is_dir()
for port in ports.values():
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', port))
out.mkdir(exist_ok=False)
work.mkdir(exist_ok=False)
sockdir = work / 'socket'
sockdir.mkdir()
certdir = work / 'certificate'
certdir.mkdir()
cluster = str(uuid.uuid4())
incarnations = {node: str(uuid.uuid4()) for node in ports}
result = {'scope': __doc__, 'started': time.time(), 'cluster_uuid': cluster,
          'ports': ports, 'incarnations': incarnations, 'steps': [], 'passed': False,
          'start_attempted_nodes': [], 'started_nodes': [], 'failure_stopped_nodes': []}

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    os.replace(tmp, out / 'result.json')

def run(label, command, timeout=300):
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
    return proc.stdout

def query(node, statement, args=(), configure=None):
    conn = psycopg2.connect(host=str(sockdir), port=ports[node], user='postgres',
                            dbname='postgres', connect_timeout=10)
    conn.autocommit = True
    try:
        with conn.cursor() as q:
            q.execute('SET statement_timeout=600000')
            if configure:
                q.execute(configure)
            q.execute(statement, args)
            return q.fetchall() if q.description else None
    finally:
        conn.close()

def owns_running_node(node):
    data = work / ('node' + str(node))
    lines = (data / 'postmaster.pid').read_text().splitlines()
    assert len(lines) >= 4 and lines[1] == str(data) and int(lines[3]) == ports[node]
    pid = int(lines[0])
    assert pid > 1 and str(data).encode() in Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0')
    return pid

try:
    save()
    identifiers = {}
    for node, port in ports.items():
        data = work / ('node' + str(node))
        run('init_' + str(node), [str(bin_dir / 'pg_raft_initdb'), '--pg-bin', str(bin_dir),
            '--node-id', str(node), '--cluster-uuid', cluster, '--bootstrap-voters', '1,2,3',
            '-D', str(data), '--', '-U', 'postgres', '--no-locale', '--encoding=UTF8', '--auth=trust'])
        control = run('controldata_' + str(node), [str(bin_dir / 'pg_controldata'), str(data)])
        match = re.search(r'^Database system identifier:\s*(\d+)\s*$', control, re.M)
        assert match, 'missing system identifier'
        identifiers[node] = match[1]
        peers = ','.join(f'{other}@127.0.0.1:{ports[other]}' for other in ports)
        with (data / 'postgresql.conf').open('a') as config:
            config.write(f"""
listen_addresses = '127.0.0.1'
port = {port}
unix_socket_directories = '{sockdir}'
shared_preload_libraries = 'citus,pg_partdist,pg_raft'
shared_buffers = '64MB'
max_connections = 60
max_worker_processes = 32
max_prepared_transactions = 100
fsync = on
full_page_writes = on
pg_raft.node_id = {node}
pg_raft.raft_enabled = on
pg_raft.peers = '{peers}'
pg_raft.coordinator_node_id = 1
pg_raft.max_groups = 256
pg_raft.election_timeout_ms = 15000
pg_partdist.tso_master = {'on' if node == 1 else 'off'}
pg_partdist.tso_conninfo = 'host=127.0.0.1 port={ports[1]} dbname=postgres user=postgres'
shardpg.first_shard_coordinator = on
shardpg.prepare_timeout_ms = 120000
citus.recover_2pc_interval = -1
""")
        (data / 'pg_hba.conf').write_text('local all all trust\nhost all all 127.0.0.1/32 trust\n')
    result['system_identifiers'] = identifiers
    save()
    members = ','.join(f'{n}:{identifiers[n]}:{incarnations[n]}' for n in ports)
    run('genesis_create', [str(bin_dir / 'pg_raft_node_genesis'), 'create', str(certdir), cluster, members])
    for node in ports:
        data = work / ('node' + str(node))
        run('genesis_install_' + str(node), [str(bin_dir / 'pg_raft_node_genesis'), 'install',
            str(data), str(certdir), str(node), identifiers[node], incarnations[node]])
    for node in ports:
        data = work / ('node' + str(node))
        result['start_attempted_nodes'].append(node)
        save()
        run('start_' + str(node), [str(bin_dir / 'pg_ctl'), '-D', str(data), '-l',
            str(out / ('server_' + str(node) + '.log')), '-w', '-t', '120', 'start'], timeout=150)
        result['started_nodes'].append(node)
        owns_running_node(node)
        save()
    for node in ports:
        query(node, 'CREATE EXTENSION citus')
        query(node, 'CREATE EXTENSION pg_partdist', configure='SET citus.enable_ddl_propagation=off')
        query(node, 'CREATE EXTENSION pg_raft', configure='SET citus.enable_ddl_propagation=off')
        for other in ports:
            query(node, 'INSERT INTO partdist.node_map(node_id,hostname,port,status,last_heartbeat) '
                        "VALUES (%s,'127.0.0.1',%s,'active',now())", (other, ports[other]))
    for node in (2, 3):
        query(1, 'SELECT citus_add_node(%s,%s)', ('127.0.0.1', ports[node]),
              configure='SET shardpg.first_shard_coordinator=off')
    deadline = time.monotonic() + 300
    while True:
        states = {node: query(node, 'SELECT state,current_term,leader_node_id,commit_index,last_applied '
                                    'FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
                  for node in ports}
        leaders = [node for node, state in states.items() if state[0] == 'leader']
        if len(leaders) == 1 and all(state[0] in ('leader', 'follower') for state in states.values()):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError('fresh control quorum did not converge: ' + repr(states))
        time.sleep(1)
    result['base_states'] = states
    result['leader'] = leaders[0]
    result['bootstrap_addresses'] = {}
    for node in ports:
        request_id = str(uuid.uuid4())
        result['bootstrap_addresses'][node] = {'request_id': request_id, 'started': True}
        save()
        outcome = query(leaders[0],
            'SELECT partdist.pg_raft_register_node_address(%s,%s,%s::uuid,%s,%s,%s::uuid)',
            (node, identifiers[node], incarnations[node], '127.0.0.1', ports[node], request_id))[0][0]
        result['bootstrap_addresses'][node]['outcome'] = outcome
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
                owns_running_node(node)
                run('failure_stop_' + str(node), [str(bin_dir / 'pg_ctl'), '-D',
                    str(work / ('node' + str(node))), '-m', 'fast', '-w', '-t', '120', 'stop'], timeout=150)
                result['failure_stopped_nodes'].append(node)
            except FileNotFoundError:
                continue
            except BaseException as stop_error:
                result.setdefault('stop_errors', {})[node] = repr(stop_error)
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'cluster': str(work), 'evidence': str(out)}))
