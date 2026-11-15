"""Exercise initial leader self-address registration through the real Raft path.

Runs one disposable single-voter cluster in the designated container, tests
the exact committed request across a normal restart, and stops only its own
postmaster. It is not a multi-node quorum or power-loss test.
"""
import hashlib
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
work = root / 'self-genesis-live-r566'
out = root / 'evidence/self-genesis-live-r566'
runtime = root / 'runtime-self-genesis-r554'
build = root / 'build-self-genesis-r554'
bin_dir = runtime / 'bin'
data = work / 'data'
port = 19101
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and runtime.resolve() == runtime and build.resolve() == build
assert not os.path.lexists(work) and not os.path.lexists(out)
prior = json.loads((root / 'evidence/build-self-genesis-r554/result.json').read_text())
assert prior['passed'] is True
assert hashlib.sha256((build / 'src/raft_consensus.c').read_bytes()).hexdigest() == prior['source_sha256']
assert hashlib.sha256((runtime / 'lib/postgresql/pg_raft.so').read_bytes()).hexdigest() == prior['library_sha256']
with socket.socket() as probe:
    probe.bind(('127.0.0.1', port))
out.mkdir(exist_ok=False)
work.mkdir(exist_ok=False)
sockdir, certdir = work / 'socket', work / 'certificate'
sockdir.mkdir()
certdir.mkdir()
cluster, incarnation, request_id = str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4())
result = {'scope': __doc__, 'started': time.time(), 'steps': [], 'passed': False,
          'server_started': False, 'server_stopped': False, 'request_id': request_id,
          'cluster_uuid': cluster, 'incarnation': incarnation, 'port': port,
          'source_sha256': prior['source_sha256'], 'library_sha256': prior['library_sha256']}

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    os.replace(tmp, out / 'result.json')

def run(label, command, timeout=300):
    step = {'label': label, 'command': command, 'started': time.time()}
    result['steps'].append(step)
    save()
    proc = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                          timeout=timeout, check=False, env=dict(os.environ, LC_ALL='C'))
    (out / (label + '.log')).write_text(proc.stdout)
    step.update({'returncode': proc.returncode, 'finished': time.time()})
    save()
    if proc.returncode:
        raise RuntimeError(label + ' failed; inspect retained log')
    return proc.stdout

def owned_postmaster():
    lines = (data / 'postmaster.pid').read_text().splitlines()
    assert len(lines) >= 4 and lines[1] == str(data) and int(lines[3]) == port
    pid = int(lines[0])
    assert pid > 1 and str(data).encode() in Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0')
    return pid

def sql(statement, args=(), setup=None):
    conn = psycopg2.connect(host=str(sockdir), port=port, user='postgres', dbname='postgres', connect_timeout=30)
    conn.autocommit = True
    try:
        with conn.cursor() as q:
            q.execute('SET statement_timeout=120000')
            if setup:
                q.execute(setup)
            q.execute(statement, args)
            return q.fetchall() if q.description else None
    finally:
        conn.close()

def wait_leader(timeout=300):
    deadline = time.monotonic() + timeout
    while True:
        rows = sql('SELECT state,current_term,commit_index,last_applied,last_log_index '
                   'FROM partdist.pg_raft_group_status() WHERE group_id=0')
        if len(rows) == 1 and rows[0][0] == 'leader':
            return rows[0]
        if time.monotonic() >= deadline:
            raise RuntimeError('single-voter control group did not elect leader: ' + repr(rows))
        time.sleep(1)

def start(label):
    result['start_attempted'] = True
    save()
    run(label, [str(bin_dir / 'pg_ctl'), '-D', str(data), '-l', str(out / (label + '-server.log')),
                '-w', '-t', '120', 'start'], timeout=150)
    result['server_started'] = True
    result['postmaster_pid'] = owned_postmaster()
    save()

def stop(label):
    result['postmaster_pid_before_' + label] = owned_postmaster()
    run(label, [str(bin_dir / 'pg_ctl'), '-D', str(data), '-m', 'fast', '-w', '-t', '120', 'stop'], timeout=150)
    result['server_stopped'] = True
    save()

try:
    save()
    run('init', [str(bin_dir / 'pg_raft_initdb'), '--pg-bin', str(bin_dir), '--node-id', '1',
                 '--cluster-uuid', cluster, '--bootstrap-voters', '1', '-D', str(data), '--',
                 '-U', 'postgres', '--no-locale', '--encoding=UTF8', '--auth=trust'])
    control = run('controldata', [str(bin_dir / 'pg_controldata'), str(data)])
    match = re.search(r'^Database system identifier:\s*(\d+)\s*$', control, re.M)
    assert match
    system_identifier = match[1]
    result['system_identifier'] = system_identifier
    run('genesis_create', [str(bin_dir / 'pg_raft_node_genesis'), 'create', str(certdir), cluster,
                           f'1:{system_identifier}:{incarnation}'])
    run('genesis_install', [str(bin_dir / 'pg_raft_node_genesis'), 'install', str(data), str(certdir),
                            '1', system_identifier, incarnation])
    with (data / 'postgresql.conf').open('a') as config:
        config.write(f"""
listen_addresses = '127.0.0.1'
port = {port}
unix_socket_directories = '{sockdir}'
shared_preload_libraries = 'citus,pg_partdist,pg_raft'
shared_buffers = '64MB'
max_connections = 40
max_worker_processes = 24
max_prepared_transactions = 40
fsync = on
full_page_writes = on
pg_raft.node_id = 1
pg_raft.raft_enabled = on
pg_raft.peers = '1@127.0.0.1:{port}'
pg_raft.coordinator_node_id = 1
pg_raft.max_groups = 64
pg_raft.election_timeout_ms = 20000
pg_partdist.tso_master = on
pg_partdist.tso_conninfo = 'host=127.0.0.1 port={port} dbname=postgres user=postgres'
shardpg.first_shard_coordinator = on
citus.recover_2pc_interval = -1
""")
    (data / 'pg_hba.conf').write_text('local all all trust\nhost all all 127.0.0.1/32 trust\n')
    start('start_first')
    sql('CREATE EXTENSION citus')
    sql('CREATE EXTENSION pg_partdist', setup='SET citus.enable_ddl_propagation=off')
    sql('CREATE EXTENSION pg_raft', setup='SET citus.enable_ddl_propagation=off')
    sql("INSERT INTO partdist.node_map(node_id,hostname,port,status,last_heartbeat) "
        "VALUES (1,'127.0.0.1',%s,'active',now())", (port,))
    result['before'] = wait_leader()
    result['request_started'] = True
    save()
    statement = 'SELECT partdist.pg_raft_register_node_address(%s,%s,%s::uuid,%s,%s,%s::uuid)'
    params = (1, system_identifier, incarnation, '127.0.0.1', port, request_id)
    first = sql(statement, params)[0][0]
    result['request_returned'] = True
    result['first'] = first
    save()
    assert first['state'] == 'control_committed' and first['control_index'] > 0
    registered = sql('SELECT partdist.pg_raft_registered_node_identity(1)')[0][0]
    assert registered['state'] == 'active' and registered['hostname'] == '127.0.0.1' and registered['port'] == port
    assert registered['incarnation'] == incarnation and registered['system_identifier'] == system_identifier
    result['registered_before_restart'] = registered
    stop('stop_for_restart')
    result['server_stopped'] = False
    start('start_after_restart')
    result['after_restart'] = wait_leader()
    retry = sql(statement, params)[0][0]
    result['retry'] = retry
    assert retry['state'] == 'control_committed' and retry['control_index'] == first['control_index']
    registered_after = sql('SELECT partdist.pg_raft_registered_node_identity(1)')[0][0]
    assert registered_after['state'] == 'active' and registered_after['hostname'] == '127.0.0.1'
    assert registered_after['port'] == port and registered_after['incarnation'] == incarnation
    result['registered_after_restart'] = registered_after
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    if result.get('start_attempted') and not result['server_stopped']:
        try:
            if (data / 'postmaster.pid').exists():
                stop('final_stop')
        except BaseException as exc:
            result['stop_error'] = repr(exc)
            result['passed'] = False
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'evidence': str(out)}))
