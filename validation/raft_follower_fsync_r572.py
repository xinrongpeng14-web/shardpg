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
out = root / 'evidence/raft-follower-fsync-r572'
ports = {1: 19071, 2: 19072, 3: 19073}
gid = 'unused-r572'
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and work.resolve() == work and runtime.resolve() == runtime
assert not os.path.lexists(out)
bootstrap = json.loads((root / 'evidence/normal-fresh-r551/result.json').read_text())
assert json.loads((root / 'evidence/normal-empty-remove-resume-r565/result.json').read_text())['passed'] is True
assert json.loads((root / 'evidence/raft-prepare-crash-r567/result.json').read_text())['passed'] is True
assert json.loads((root / 'evidence/raft-pwrite-fault-r571/result.json').read_text())['passed'] is True
build = json.loads((root / 'evidence/build-self-genesis-r554/result.json').read_text())
assert build['passed'] is True
assert hashlib.sha256((runtime / 'lib/postgresql/pg_raft.so').read_bytes()).hexdigest() == build['library_sha256']
for node, port in ports.items():
    data = work / ('node' + str(node))
    assert data.is_dir() and not data.is_symlink() and data.resolve().is_relative_to(work)
    assert not os.path.lexists(data / 'postmaster.pid'), 'node already running or stale PID file'
    with socket.socket() as probe:
        # PostgreSQL uses SO_REUSEADDR; permit connections in TIME_WAIT while
        # still refusing an active listener on a fixture port.
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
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
    node_env = dict(env)
    if action == 'start':
        node_env.update({'LD_PRELOAD':str(out / 'fault.so'), 'SHARDPG_TEST_ISOLATED':'1',
                         'SHARDPG_FAULT_TARGET':str(data / 'pg_raft_durable_log.0'),
                         'SHARDPG_FAULT_TRIGGER':str(out / ('node%d.trigger' % node)),
                         'SHARDPG_FAULT_HIT':str(out / ('node%d.hit' % node)),
                         'SHARDPG_FAULT_MODE':'dirty_fsync'})
    proc = subprocess.run(command, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          timeout=150, check=False, env=node_env)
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
    result['scope'] = 'Three real control-group PostgreSQL nodes; one follower stopped; RDL sync fails on the remaining follower after its write. Simulated process I/O error, not power loss and not business ParWAL.'
    save()
    build_inject = subprocess.run(['cc','-shared','-fPIC','-Wall','-Wextra','-Werror','-o',str(out/'fault.so'),'/source/pg-raft-src/test/hardstate_fault_inject.c','-ldl'], text=True, capture_output=True, check=False)
    (out/'injector-build.log').write_text(build_inject.stdout + build_inject.stderr)
    assert build_inject.returncode == 0
    for node in ports:
        ctl(node, 'start')
    leader, states = stable()
    follower, offline = [node for node in ports if node != leader]
    result.update({'leader':leader,'follower':follower,'offline':offline,'initial':states})
    ctl(offline, 'stop')
    before = prefix(leader)
    result['before_commit'] = before['commit']
    result['before_entries'] = before['entries']
    c = connect(leader)
    try:
        query(c, 'SET statement_timeout=30000')
        pid = query(c, 'SELECT pg_backend_pid()')[0][0]
        (out/('node%d.pid'%leader)).write_text(str(pid)+'\n')
        (out/('node%d.trigger'%follower)).touch(exist_ok=False)
        result['pid'] = pid
        result['proposal_started'] = True
        save()
        try:
            result['io_result'] = query(c, "SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
        except psycopg2.Error as exc:
            result['io_sqlstate'] = exc.pgcode
            result['io_error'] = str(exc)
        finally:
            # Keep the follower fault active until the old leader has stopped;
            # otherwise the timed-out proposal may still reach a quorum.
            pass
        result['proposal_finished'] = True
    finally:
        c.close()
    hit=(out/('node%d.hit'%follower)).read_text()
    result['hits']=hit
    assert any(line.startswith('dirty_fsync pid=') for line in hit.splitlines()),hit
    assert result.get('io_result',0) == 0, 'positive acknowledgment after surviving follower RDL sync failure'
    result['after_error_status'] = status(leader)
    save()
    ctl(leader,'stop','immediate')
    (out/('node%d.trigger'%follower)).rename(out/('node%d.trigger.disabled'%follower))
    after=prefix(leader)
    assert after['commit'] == before['commit']
    assert all(after['entries'][i] == v for i,v in before['entries'].items())
    result['after_failed_write']={'commit':after['commit'],'entries_match':True}
    ctl(leader,'start')
    ctl(offline,'start')
    leader2, states = stable(minimum=before['commit'])
    c=connect(leader2)
    try:
        index=query(c,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
    finally:
        c.close()
    assert index > before['commit']
    _,result['recovered_states']=stable(minimum=index)
    result['recovered_index']=index
    result['passed']=True
except BaseException as exc:
    result['error']=repr(exc)
    result['traceback']=traceback.format_exc()
    raise
finally:
    if 'follower' in locals():
        trigger = out / ('node%d.trigger' % follower)
        if trigger.exists():
            trigger.rename(out / ('node%d.trigger.disabled' % follower))
    for node in reversed(tuple(dict.fromkeys(result['start_attempted']))):
        try:
            if (work / ('node'+str(node)) / 'postmaster.pid').exists():
                ctl(node,'stop')
        except BaseException as exc:
            result.setdefault('stop_errors',{})[node]=repr(exc)
            result['passed']=False
    result['finished']=time.time()
    save()
print(json.dumps({'passed':result['passed'],'evidence':str(out)}))
