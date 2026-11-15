"""Verify a control RDL descriptor and local PG WAL across PREPARE/COMMIT PREPARED crashes.

Uses only the stopped r551 disposable nodes 1/2/3 and the private r554
runtime. One follower is stopped before the actual proposal. The test checks
the independent leader and follower RDL, PREPARE, immediate PostgreSQL
shutdown, restart, COMMIT PREPARED, a second crash and a later quorum proposal. It is a
process-crash test, not a power-loss test or a business ParWAL test; the probe table is local.
"""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import importlib.util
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
runtime = root / 'runtime-self-genesis-r554'
out = root / 'evidence/raft-prepare-commit-r570'
ports = {1: 19071, 2: 19072, 3: 19073}
gid = 'raft-durability-r570'
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and work.resolve() == work and runtime.resolve() == runtime
assert not os.path.lexists(out)
bootstrap = json.loads((root / 'evidence/normal-fresh-r551/result.json').read_text())
assert json.loads((root / 'evidence/normal-empty-remove-resume-r565/result.json').read_text())['passed'] is True
assert json.loads((root / 'evidence/raft-prepare-crash-r567/result.json').read_text())['passed'] is True
assert json.loads((root / 'evidence/raft-prepare-commit-resume-r569/result.json').read_text())['passed'] is True
build = json.loads((root / 'evidence/build-self-genesis-r554/result.json').read_text())
assert build['passed'] is True
assert hashlib.sha256((runtime / 'lib/postgresql/pg_raft.so').read_bytes()).hexdigest() == build['library_sha256']
for node, port in ports.items():
    data = work / ('node' + str(node))
    assert data.is_dir() and not data.is_symlink() and data.resolve().is_relative_to(work)
    assert not os.path.lexists(data / 'postmaster.pid'), 'node already running or stale PID file'
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', port))
spec = importlib.util.spec_from_file_location('durable_prefix_reader', '/source/validation/read_durable_prefix_r391.py')
reader = importlib.util.module_from_spec(spec)
spec.loader.exec_module(reader)
out.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'steps': [], 'passed': False,
          'start_attempted': [], 'prepared_returned': False, 'commit_returned': False,
          'source_sha256': build['source_sha256'], 'library_sha256': build['library_sha256']}
cluster = bootstrap['cluster_uuid']
env = dict(os.environ, LC_ALL='C', PGPASSFILE=str(work / 'pgpass-r552'))
txn = None

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    os.replace(tmp, out / 'result.json')

def owned(node):
    data = work / ('node' + str(node))
    lines = (data / 'postmaster.pid').read_text().splitlines()
    assert len(lines) >= 4 and lines[1] == str(data) and int(lines[3]) == ports[node]
    pid = int(lines[0])
    assert pid > 1 and str(data).encode() in Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0')
    return pid

def ctl(node, action, mode='fast'):
    data = work / ('node' + str(node))
    command = [str(runtime / 'bin/pg_ctl'), '-D', str(data)]
    if action == 'start':
        assert not os.path.lexists(data / 'postmaster.pid')
        result['start_attempted'].append(node)
        command += ['-l', str(out / ('server-node' + str(node) + '.log')), '-w', '-t', '120', 'start']
    else:
        owned(node)
        command += ['-m', mode, '-w', '-t', '120', 'stop']
    step = {'label': action + '_' + str(node), 'mode': mode, 'started': time.time(), 'command': command}
    result['steps'].append(step)
    save()
    proc = subprocess.run(command, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          timeout=150, check=False, env=env)
    label = '%02d-%s-%s.log' % (len(result['steps']), action, node)
    (out / label).write_text(proc.stdout)
    step.update({'returncode': proc.returncode, 'finished': time.time(), 'log': label})
    save()
    if proc.returncode:
        raise RuntimeError(step['label'] + ' failed; inspect retained log')
    if action == 'start':
        owned(node)

def connect(node):
    conn = psycopg2.connect(host=str(work / 'socket'), port=ports[node], user='postgres',
                            dbname='postgres', connect_timeout=30)
    conn.autocommit = True
    return conn

def query(conn, statement, args=()):
    with conn.cursor() as q:
        q.execute(statement, args)
        return q.fetchall() if q.description else []

def status(node):
    conn = connect(node)
    try:
        rows = query(conn, 'SELECT state,current_term,leader_node_id,commit_index,last_applied,last_log_index '
                           'FROM partdist.pg_raft_group_status() WHERE group_id=0')
        assert len(rows) == 1
        return rows[0]
    finally:
        conn.close()

def all_status():
    with ThreadPoolExecutor(max_workers=3) as pool:
        values = list(pool.map(status, (1, 2, 3)))
    return dict(zip((1, 2, 3), values))

def stable(timeout=300, minimum=0):
    deadline = time.monotonic() + timeout
    while True:
        try:
            states = all_status()
        except (psycopg2.Error, OSError) as exc:
            result['last_status_error'] = repr(exc)
            save()
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)
            continue
        leaders = [node for node, state in states.items() if state[0] == 'leader']
        if (len(leaders) == 1 and all(s[0] in ('leader', 'follower') and s[2] == leaders[0]
                                      and s[3] >= minimum and s[4] >= minimum for s in states.values())
                and len({s[1] for s in states.values()}) == 1):
            return leaders[0], states
        if time.monotonic() >= deadline:
            raise RuntimeError('control group did not converge: ' + repr(states))
        time.sleep(1)

def prefix(node):
    return reader.prefix(work / ('node' + str(node)), 0, node, cluster)

try:
    save()
    for node in ports:
        ctl(node, 'start')
    leader, states = stable()
    follower, offline = [node for node in ports if node != leader]
    result.update({'leader': leader, 'follower': follower, 'offline': offline, 'initial': states})
    conn = connect(leader)
    try:
        assert query(conn, 'SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s', (gid,))[0][0] == 0
        assert query(conn, "SELECT current_setting('shardpg.first_shard_coordinator')")[0][0] == 'on'
    finally:
        conn.close()
    conn = connect(leader)
    try:
        assert query(conn, "SELECT to_regclass('public.r570_local_pgwal_probe')")[0][0] is None
        query(conn, 'SET citus.enable_ddl_propagation=off')
        query(conn, 'CREATE TABLE public.r570_local_pgwal_probe(id integer PRIMARY KEY, payload text NOT NULL)')
    finally:
        conn.close()
    ctl(offline, 'stop')
    txn = connect(leader)
    txn.autocommit = False
    query(txn, 'SET LOCAL statement_timeout=120000')
    query(txn, "INSERT INTO public.r570_local_pgwal_probe VALUES (570,'prepared-row')")
    observer = connect(leader)
    try:
        result['row_visible_before_prepare'] = query(observer, 'SELECT count(*) FROM public.r570_local_pgwal_probe')[0][0]
        assert result['row_visible_before_prepare'] == 0
    finally:
        observer.close()
    result['proposal_started'] = True
    save()
    index = query(txn, "SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
    result['proposal_returned'] = True
    result['index'] = index
    save()
    assert index > 0
    descriptor_sql = 'SELECT count(*) FROM partdist.raft_log WHERE group_id=0 AND log_index=%s'
    result['descriptor_visibility_before_prepare'] = {'caller': query(txn, descriptor_sql, (index,))[0][0]}
    for node, label in ((leader, 'other_local'), (follower, 'follower')):
        conn = connect(node)
        try:
            result['descriptor_visibility_before_prepare'][label] = query(conn, descriptor_sql, (index,))[0][0]
        finally:
            conn.close()
    leader_rdl = prefix(leader)
    assert leader_rdl['commit'] >= index
    # Follower commit-index propagation is asynchronous even when its append
    # was part of the leader's majority; wait for the committed-prefix reader.
    deadline = time.monotonic() + 120
    while True:
        follower_rdl = prefix(follower)
        if follower_rdl['commit'] >= index:
            break
        if time.monotonic() >= deadline:
            raise RuntimeError('follower commit index did not converge before PREPARE')
        time.sleep(1)
    assert leader_rdl['entries'][index] == follower_rdl['entries'][index]
    result['durable_before_prepare'] = {'leader_commit': leader_rdl['commit'],
        'follower_commit': follower_rdl['commit'], 'descriptor': leader_rdl['entries'][index]}
    save()
    query(txn, "PREPARE TRANSACTION '" + gid + "'")
    result['prepared_returned'] = True
    txn.close()
    txn = None
    conn = connect(leader)
    try:
        assert query(conn, 'SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s', (gid,))[0][0] == 1
    finally:
        conn.close()
    save()
    ctl(follower, 'stop')
    ctl(leader, 'stop', 'immediate')
    result['immediate_stop_returned'] = True
    save()
    ctl(leader, 'start')
    deadline = time.monotonic() + 180
    result['first_recovery_samples'] = []
    while True:
        after = status(leader)
        result['first_recovery_samples'].append({'at': time.time(), 'state': after})
        save()
        if after[0] in ('follower', 'candidate', 'leader'):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError('first crash restart did not recover Raft log: ' + repr(after))
        time.sleep(2)
    result['after_crash_restart'] = after
    crash_rdl = prefix(leader)
    assert crash_rdl['commit'] >= index and crash_rdl['entries'][index] == leader_rdl['entries'][index]
    result['durable_after_crash'] = {'commit': crash_rdl['commit'], 'descriptor': crash_rdl['entries'][index]}
    conn = connect(leader)
    try:
        assert query(conn, 'SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s', (gid,))[0][0] == 1
        result['row_visible_after_crash_before_commit'] = query(conn, 'SELECT count(*) FROM public.r570_local_pgwal_probe')[0][0]
        assert result['row_visible_after_crash_before_commit'] == 0
        result['commit_started'] = True
        save()
        query(conn, "COMMIT PREPARED '" + gid + "'")
        result['commit_returned'] = True
        result['row_visible_after_commit'] = query(conn, 'SELECT count(*) FROM public.r570_local_pgwal_probe WHERE id=570')[0][0]
        assert result['row_visible_after_commit'] == 1
    finally:
        conn.close()
    committed_rdl = prefix(leader)
    assert committed_rdl['commit'] >= index and committed_rdl['entries'][index] == leader_rdl['entries'][index]
    result['durable_after_commit'] = {'commit': committed_rdl['commit'], 'descriptor': committed_rdl['entries'][index]}
    save()
    ctl(leader, 'stop', 'immediate')
    ctl(leader, 'start')
    conn = connect(leader)
    try:
        result['row_visible_after_commit_crash'] = query(conn, 'SELECT count(*) FROM public.r570_local_pgwal_probe WHERE id=570')[0][0]
        result['prepared_after_commit_crash'] = query(conn, 'SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s', (gid,))[0][0]
        assert result['row_visible_after_commit_crash'] == 1 and result['prepared_after_commit_crash'] == 0
    finally:
        conn.close()
    postcommit_rdl = prefix(leader)
    assert postcommit_rdl['commit'] >= index and postcommit_rdl['entries'][index] == leader_rdl['entries'][index]
    result['durable_after_commit_crash'] = {'commit': postcommit_rdl['commit'], 'descriptor': postcommit_rdl['entries'][index]}
    save()
    for node in (follower, offline):
        ctl(node, 'start')
    leader2, states = stable(minimum=index)
    conn = connect(leader2)
    try:
        next_index = query(conn, "SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
    finally:
        conn.close()
    assert next_index > index
    _, result['after_quorum_recovery'] = stable(minimum=next_index)
    result['next_index'] = next_index
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    if txn is not None:
        txn.close()
    for node in reversed(tuple(dict.fromkeys(result['start_attempted']))):
        try:
            if (work / ('node' + str(node)) / 'postmaster.pid').exists():
                ctl(node, 'stop')
        except BaseException as exc:
            result.setdefault('stop_errors', {})[node] = repr(exc)
            result['passed'] = False
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'evidence': str(out)}))
