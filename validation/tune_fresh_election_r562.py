"""Tune election timeouts only on the four owned r551 fixture instances.

The add precheck has not proposed membership. This preserves node79's data
and identity and waits for a stable, caught-up initial control group.
"""
import json
import os
from pathlib import Path
import socket
import time
import traceback
from concurrent.futures import ThreadPoolExecutor

import psycopg2

root = Path('/work/scale-e2e-v8')
work = root / 'normal-fresh-r551'
out = root / 'evidence/tune-fresh-election-r562'
passfile = work / 'pgpass-r552'
ports = {1: 19071, 2: 19072, 3: 19073, 79: 19079}
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert work.resolve() == work and passfile.is_file() and not os.path.lexists(out)
previous = json.loads((root / 'evidence/normal-fresh-add-resume-r561/result.json').read_text())
assert previous['passed'] is False and [s['label'] for s in previous['steps']] == ['prepare', 'prepare_repeat', 'add_check']
assert [s['returncode'] for s in previous['steps']] == [0, 0, 1]
assert '2 个 Leader' in (root / 'evidence/normal-fresh-add-resume-r561/add_check.log').read_text()
for node, port in ports.items():
    data = work / ('node' + str(node))
    assert data.is_dir() and data.resolve().is_relative_to(work) and not data.is_symlink()
    lines = (data / 'postmaster.pid').read_text().splitlines()
    assert len(lines) >= 4 and lines[1] == str(data) and int(lines[3]) == port
    pid = int(lines[0])
    assert pid > 1 and str(data).encode() in Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0')
out.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'changed': [], 'samples': [], 'passed': False}

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    os.replace(tmp, out / 'result.json')

def connect(node):
    conn = psycopg2.connect(host='127.0.0.1', port=ports[node], user='postgres', dbname='postgres',
                            passfile=str(passfile), connect_timeout=30)
    conn.autocommit = True
    return conn

def sample(node):
    conn = connect(node)
    try:
        with conn.cursor() as q:
            q.execute('SET statement_timeout=120000')
            q.execute('SELECT state,current_term,leader_node_id,commit_index,last_applied,last_log_index '
                      'FROM partdist.pg_raft_group_status() WHERE group_id=0')
            rows = q.fetchall()
            assert len(rows) == 1
            return rows[0]
    finally:
        conn.close()

try:
    save()
    for node in ports:
        conn = connect(node)
        try:
            with conn.cursor() as q:
                q.execute('SET statement_timeout=120000')
                q.execute("SELECT current_setting('pg_raft.node_id')::integer,partdist.pg_raft_cluster_uuid()")
                identity = q.fetchone()
                assert identity == (node, previous['identity_before']['cluster_uuid'])
                q.execute("ALTER SYSTEM SET pg_raft.election_timeout_ms = '20000'")
                q.execute('SELECT pg_reload_conf()')
                assert q.fetchone() == (True,)
        finally:
            conn.close()
        result['changed'].append(node)
        save()
    for node in ports:
        reload_deadline = time.monotonic() + 60
        while True:
            conn = connect(node)
            try:
                with conn.cursor() as q:
                    q.execute("SELECT current_setting('pg_raft.election_timeout_ms')")
                    value = q.fetchone()[0]
            finally:
                conn.close()
            if value in ('20s', '20000ms', '20000'):
                break
            if time.monotonic() >= reload_deadline:
                raise RuntimeError('node %s did not reload election timeout: %s' % (node, value))
            time.sleep(1)
    deadline, stable = time.monotonic() + 300, 0
    last_term = None
    while stable < 3:
        with ThreadPoolExecutor(max_workers=3) as pool:
            states = list(pool.map(sample, (1, 2, 3)))
        result['samples'].append(states)
        save()
        leaders = [i + 1 for i, state in enumerate(states) if state[0] == 'leader']
        terms = {state[1] for state in states}
        commits = {state[3] for state in states}
        applied = {state[4] for state in states}
        ok = len(leaders) == 1 and len(terms) == 1 and len(commits) == 1 and len(applied) == 1 and all(
            state[0] in ('leader', 'follower') and state[2] == leaders[0] for state in states)
        term = next(iter(terms)) if len(terms) == 1 else None
        stable = stable + 1 if ok and term == last_term else (1 if ok else 0)
        last_term = term
        if time.monotonic() >= deadline:
            raise RuntimeError('control quorum did not stabilize: ' + repr(states))
        if stable < 3:
            time.sleep(3)
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'evidence': str(out)}))
