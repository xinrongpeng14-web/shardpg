"""Resume the original r568 prepared transaction after its recovery observation.

Resumes the unresolved original r568 prepared transaction on its stopped
r551 test nodes and private r554 runtime. After checking recovery it runs
COMMIT PREPARED once, tests a subsequent immediate restart and restores the
quorum. It is a process-crash test, not a power-loss or business ParWAL test.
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
out = root / 'evidence/raft-prepare-commit-resume-r569'
ports = {1: 19071, 2: 19072, 3: 19073}
gid = 'raft-durability-r568'
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and work.resolve() == work and runtime.resolve() == runtime
assert not os.path.lexists(out)
bootstrap = json.loads((root / 'evidence/normal-fresh-r551/result.json').read_text())
assert json.loads((root / 'evidence/normal-empty-remove-resume-r565/result.json').read_text())['passed'] is True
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
previous = json.loads((root / 'evidence/raft-prepare-commit-r568/result.json').read_text())
assert previous['passed'] is False and previous['prepared_returned'] is True
assert not previous.get('commit_started') and not previous.get('stop_errors')
assert previous['after_crash_restart'][0] == 'log_unavailable'
assert previous['leader'] in ports and previous['index'] > 0
out.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'steps': [], 'passed': False,
          'start_attempted': [], 'prepared_returned': True, 'commit_returned': False,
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
    leader, follower, offline = previous['leader'], previous['follower'], previous['offline']
    index = previous['index']
    result.update({'leader': leader, 'follower': follower, 'offline': offline, 'index': index,
                   'original_gid': gid, 'previous_first_restart': previous['after_crash_restart']})
    ctl(leader, 'start')
    conn = connect(leader)
    try:
        result['prepared_before'] = query(conn, 'SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s', (gid,))[0][0]
        result['row_before'] = query(conn, 'SELECT count(*) FROM public.r568_local_pgwal_probe')[0][0]
        assert result['prepared_before'] == 1 and result['row_before'] == 0
    finally:
        conn.close()
    result['recovery_samples'] = []
    deadline = time.monotonic() + 180
    while True:
        observation = status(leader)
        result['recovery_samples'].append({'at': time.time(), 'state': observation})
        save()
        if observation[0] in ('follower', 'candidate', 'leader'):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError('original prepared transaction still has unavailable Raft log: ' + repr(observation))
        time.sleep(2)
    recovered = prefix(leader)
    assert recovered['commit'] >= index and recovered['entries'][index] == previous['durable_before_prepare']['descriptor']
    result['recovered_before_commit'] = {'commit': recovered['commit'], 'descriptor': recovered['entries'][index]}
    conn = connect(leader)
    try:
        result['commit_started'] = True
        save()
        query(conn, "COMMIT PREPARED '" + gid + "'")
        result['commit_returned'] = True
        result['row_after_commit'] = query(conn, "SELECT count(*) FROM public.r568_local_pgwal_probe WHERE id=568 AND payload='prepared-row'")[0][0]
        result['prepared_after_commit'] = query(conn, 'SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s', (gid,))[0][0]
        assert result['row_after_commit'] == 1 and result['prepared_after_commit'] == 0
    finally:
        conn.close()
    after_commit = prefix(leader)
    assert after_commit['commit'] >= index and after_commit['entries'][index] == previous['durable_before_prepare']['descriptor']
    result['rdl_after_commit'] = {'commit': after_commit['commit'], 'descriptor': after_commit['entries'][index]}
    save()
    ctl(leader, 'stop', 'immediate')
    ctl(leader, 'start')
    conn = connect(leader)
    try:
        result['row_after_commit_crash'] = query(conn, "SELECT count(*) FROM public.r568_local_pgwal_probe WHERE id=568 AND payload='prepared-row'")[0][0]
        result['prepared_after_commit_crash'] = query(conn, 'SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s', (gid,))[0][0]
        assert result['row_after_commit_crash'] == 1 and result['prepared_after_commit_crash'] == 0
    finally:
        conn.close()
    final_rdl = prefix(leader)
    assert final_rdl['commit'] >= index and final_rdl['entries'][index] == previous['durable_before_prepare']['descriptor']
    result['rdl_after_commit_crash'] = {'commit': final_rdl['commit'], 'descriptor': final_rdl['entries'][index]}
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
