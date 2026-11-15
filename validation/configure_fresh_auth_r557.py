"""Configure SCRAM and service passfile for the isolated r551 test cluster.

The previous prepare request failed before creating a node directory. This
only changes the freshly created fixture's administrator role and restarts
its own three PostgreSQL instances; it never touches another PGDATA.
"""
import json
import os
from pathlib import Path
import socket
import stat
import subprocess
import time
import traceback

import psycopg2

root = Path('/work/scale-e2e-v8')
work = root / 'normal-fresh-r551'
out = root / 'evidence/configure-fresh-auth-r557'
runtime = root / 'runtime-self-genesis-r554'
ports = {1: 19071, 2: 19072, 3: 19073}
password_file, passfile = work / 'node79-password', work / 'pgpass-r552'
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and work.resolve() == work and runtime.resolve() == runtime
assert not os.path.lexists(out) and not os.path.lexists(work / 'node79')
assert json.loads((root / 'evidence/resume-fresh-bootstrap-r555/result.json').read_text())['passed'] is True
previous = json.loads((root / 'evidence/normal-fresh-add-r552/result.json').read_text())
assert previous['passed'] is False and len(previous['steps']) == 1 and previous['steps'][0]['returncode'] == 1
assert '未创建数据目录' in (root / 'evidence/normal-fresh-add-r552/prepare.log').read_text()
for path in (password_file, passfile):
    assert path.is_file() and not path.is_symlink() and stat.S_IMODE(path.stat().st_mode) == 0o600
out.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'steps': [], 'passed': False}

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

def run(label, command):
    step = {'label': label, 'command': command, 'started': time.time()}
    result['steps'].append(step)
    save()
    proc = subprocess.run(command, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          timeout=150, check=False, env=dict(os.environ, LC_ALL='C', PGPASSFILE=str(passfile)))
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

try:
    save()
    for node in ports:
        owned(node)
        identity = query(node, 'SELECT partdist.pg_raft_node_identity_status()')[0][0]
        assert identity['node_id'] == node and identity['state'] == 'active'
    conn = psycopg2.connect(host=str(work / 'socket'), port=ports[1], user='postgres',
                            dbname='postgres', connect_timeout=30)
    conn.autocommit = True
    try:
        with conn.cursor() as q:
            q.execute('SET statement_timeout=120000')
            q.execute("SET password_encryption='scram-sha-256'")
            # This standalone operation changes role metadata only.
            q.execute('SET shardpg.first_shard_coordinator=off')
            secret = password_file.read_text().rstrip('\n')
            try:
                q.execute('ALTER ROLE postgres PASSWORD %s', (secret,))
            finally:
                del secret
    finally:
        conn.close()
    result['password_configured'] = query(1,
        "SELECT coalesce(rolpassword LIKE 'SCRAM-SHA-256$%',false) FROM pg_authid WHERE rolname='postgres'")[0][0]
    assert result['password_configured'] is True
    save()
    for node in ports:
        data = work / ('node' + str(node))
        owned(node)
        run('stop_' + str(node), [str(runtime / 'bin/pg_ctl'), '-D', str(data),
                                  '-m', 'fast', '-w', '-t', '120', 'stop'])
        run('start_' + str(node), [str(runtime / 'bin/pg_ctl'), '-D', str(data), '-l',
            str(out / ('server_' + str(node) + '.log')), '-w', '-t', '120', 'start'])
        owned(node)
        assert query(node, 'SELECT partdist.pg_raft_node_identity_status()')[0][0]['state'] == 'active'
    deadline = time.monotonic() + 300
    while True:
        states = {node: query(node, 'SELECT state,current_term,leader_node_id,commit_index,last_applied '
                                    'FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
                  for node in ports}
        if sum(state[0] == 'leader' for state in states.values()) == 1 and all(
                state[0] in ('leader', 'follower') for state in states.values()):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError('control quorum did not converge: ' + repr(states))
        time.sleep(1)
    result['states'] = states
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'evidence': str(out)}))
