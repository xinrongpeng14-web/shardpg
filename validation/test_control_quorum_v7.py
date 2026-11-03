#!/usr/bin/env python3
"""Exercise stable three-voter control quorum in a disposable fixture.

This probes control-group election/commit only. It does not validate data
group membership changes, learner promotion, business transactions, or
power-loss durability. A client timeout is recorded as an unknown result;
the script checks the committed position separately while quorum is absent.
"""
from contextlib import closing
from datetime import datetime, timezone
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import time

import psycopg2


FIXTURE = os.environ.get('SHARDPG_TEST_FIXTURE', 'v7')
if FIXTURE not in ('v7', 'v8'):
    raise SystemExit('refusing unsupported disposable fixture')
ROOT = Path('/work') / f'scale-e2e-{FIXTURE}'
MARKER = ROOT / 'DISPOSABLE-SCALE-FIXTURE'
BIN = Path('/work/pg-install/bin')
PORT_BASE = 18731 if FIXTURE == 'v8' else 18631
PORT = {node: PORT_BASE + node for node in (1, 2, 3)}
STATUS_SQL = ('SELECT state,current_term,leader_node_id,commit_index,'
              'last_applied,last_log_index FROM partdist.pg_raft_group_status() '
              'WHERE group_id=0')


def guard(run_id):
    if not re.fullmatch(r'[a-z0-9_]{1,32}', run_id):
        raise RuntimeError('run ID must match [a-z0-9_]{1,32}')
    if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or
            not Path('/.dockerenv').is_file() or
            os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') != socket.gethostname() or
            os.geteuid() == 0 or ROOT.is_symlink() or not ROOT.is_dir() or
            MARKER.is_symlink() or not MARKER.is_file() or
            MARKER.read_bytes() != b'SHARDPG DISPOSABLE SCALE TEST ONLY\n'):
        raise RuntimeError('refusing unmarked or wrong disposable Docker fixture')
    evidence = ROOT / 'evidence'
    if evidence.is_symlink() or not evidence.is_dir():
        raise RuntimeError('fixture evidence directory is missing or a symlink')
    for node in PORT:
        data = ROOT / f'node{node}'
        if data.is_symlink() or not data.is_dir() or data.stat().st_uid != os.geteuid():
            raise RuntimeError(f'node{node} is not an owned disposable PGDATA directory')
    for binary in ('pg_ctl',):
        path = BIN / binary
        if not path.is_file() or not os.access(path, os.X_OK):
            raise RuntimeError(f'missing test PostgreSQL binary: {path}')
    out = evidence / f'control-quorum-{run_id}'
    if out.exists() or out.is_symlink():
        raise RuntimeError(f'preserving existing evidence: {out}')
    return out


def connect(node):
    conn = psycopg2.connect(host='127.0.0.1', port=PORT[node],
                            dbname='postgres', user='postgres', connect_timeout=4)
    conn.autocommit = True
    return conn


def query(node, sql):
    with closing(connect(node)) as conn, conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall() if cur.description else []


def status(node):
    row = query(node, STATUS_SQL)
    if len(row) != 1:
        raise RuntimeError(f'node{node} has no unique control-group status: {row!r}')
    state, term, leader, commit, applied, last = row[0]
    return {'state': state, 'term': int(term), 'leader': int(leader or 0),
            'commit': int(commit), 'applied': int(applied), 'last': int(last)}


def statuses(alive):
    return {str(node): status(node) for node in sorted(alive)}


def wait_for(predicate, seconds, description):
    deadline = time.monotonic() + seconds
    latest_error = None
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except (psycopg2.Error, OSError, RuntimeError) as exc:
            latest_error = repr(exc)
        time.sleep(.25)
    raise AssertionError(f'timed out waiting for {description}: {latest_error}')


def unique_leader(alive):
    snapshot = statuses(alive)
    leaders = [int(n) for n, s in snapshot.items() if s['state'] == 'leader']
    if len(leaders) == 1 and all(s['leader'] == leaders[0] for s in snapshot.values()):
        return leaders[0]
    return None


def wait_leader(alive, seconds=45):
    return wait_for(lambda: unique_leader(alive), seconds,
                    f'unique leader among {sorted(alive)}')


def wait_committed(alive, index, seconds=40):
    def check():
        rows = statuses(alive)
        return rows if all(s['commit'] >= index and s['applied'] >= index
                           for s in rows.values()) else None
    return wait_for(check, seconds, f'commit and apply >= {index} on {sorted(alive)}')


def wait_converged(alive, minimum_index, seconds=60):
    def check():
        rows = statuses(alive)
        commits = {s['commit'] for s in rows.values()}
        terms = {s['term'] for s in rows.values()}
        if (len(commits) == 1 and len(terms) == 1 and
                min(s['applied'] for s in rows.values()) >= minimum_index and
                next(iter(commits)) >= minimum_index and
                all(s['state'] in ('leader', 'follower') for s in rows.values())):
            return rows
        return None
    return wait_for(check, seconds, f'control convergence >= {minimum_index}')


def pg_ctl(node, *args):
    command = [str(BIN / 'pg_ctl'), '-D', str(ROOT / f'node{node}'), *args]
    result = subprocess.run(command, text=True, capture_output=True, timeout=120)
    return {'command': command, 'rc': result.returncode,
            'stdout': result.stdout, 'stderr': result.stderr}


def journal_info(node):
    path = ROOT / f'node{node}' / 'pg_raft_durable_log.0'
    if not path.is_file() or path.is_symlink():
        return {'path': str(path), 'exists': False}
    try:
        data = path.read_bytes()
    except OSError as exc:
        return {'path': str(path), 'read_error': repr(exc)}
    return {'path': str(path), 'exists': True, 'bytes': len(data),
            'sha256': hashlib.sha256(data).hexdigest()}


def propose(node, timeout_ms=12000):
    started = time.monotonic()
    try:
        with closing(connect(node)) as conn, conn.cursor() as cur:
            cur.execute('SET statement_timeout = %s', (timeout_ms,))
            cur.execute("SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")
            value = cur.fetchone()[0]
            return {'kind': 'reply', 'index': int(value),
                    'elapsed_ms': round((time.monotonic() - started) * 1000)}
    except psycopg2.Error as exc:
        # Timeouts, disconnects, and server errors do not prove the proposal
        # failed. The committed index is inspected independently below.
        return {'kind': 'unknown' if exc.pgcode in ('57014', '08006', '08003') else 'error',
                'sqlstate': exc.pgcode, 'message': str(exc).strip()[:1000],
                'elapsed_ms': round((time.monotonic() - started) * 1000)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    args = parser.parse_args()
    out = guard(args.run_id)

    # Confirm all live connections point to the three exact disposable data
    # directories before the first stop/proposal.
    for node in PORT:
        reported = Path(query(node, 'SHOW data_directory')[0][0]).resolve(strict=True)
        expected = ROOT / f'node{node}'
        if reported != expected:
            raise RuntimeError(f'node{node} port points to {reported}, expected {expected}')
    out.mkdir(mode=0o700)
    events_path = out / 'events.jsonl'
    result = {'fixture': str(ROOT), 'run_id': args.run_id,
              'server_logs': {str(n): str(ROOT / f'node{n}' / 'server.log') for n in PORT},
              'result': 'running'}
    stopped = set()

    def event(step, **fields):
        item = {'at_utc': datetime.now(timezone.utc).isoformat(),
                'step': step, **fields,
                'journals': {str(n): journal_info(n) for n in PORT}}
        with events_path.open('a') as stream:
            stream.write(json.dumps(item, sort_keys=True, default=str) + '\n')
            stream.flush()
            os.fsync(stream.fileno())

    def stop(node):
        response = pg_ctl(node, '-m', 'fast', '-w', '-t', '60', 'stop')
        if response['rc'] != 0:
            event('stop_node_failed', node=node, response=response)
            raise RuntimeError(f'could not stop disposable node{node}: {response}')
        stopped.add(node)
        event('stop_node', node=node, response=response)

    def start(node):
        response = pg_ctl(node, '-l', str(ROOT / f'node{node}' / 'server.log'),
                          '-w', '-t', '90', 'start')
        if response['rc'] != 0:
            event('start_node_failed', node=node, response=response)
            raise RuntimeError(f'could not restart disposable node{node}: {response}')
        stopped.discard(node)
        event('start_node', node=node, response=response)

    try:
        all_nodes = {1, 2, 3}
        leader = wait_leader(all_nodes)
        before = statuses(all_nodes)
        event('three_online_before', leader=leader, statuses=before)
        first = propose(leader)
        event('three_online_propose', leader=leader, response=first,
              statuses=statuses(all_nodes))
        if first['kind'] != 'reply' or first['index'] <= 0:
            raise AssertionError(f'three online proposal was not acknowledged: {first}')
        wait_committed(all_nodes, first['index'])

        follower_a = next(n for n in sorted(all_nodes) if n != leader)
        stop(follower_a)
        alive = all_nodes - {follower_a}
        majority_leader = wait_leader(alive)
        second = propose(majority_leader)
        event('one_follower_down_propose', down=follower_a, leader=majority_leader,
              response=second, statuses=statuses(alive))
        if second['kind'] != 'reply' or second['index'] <= first['index']:
            raise AssertionError(f'two-voter majority did not acknowledge: {second}')
        wait_committed(alive, second['index'])

        follower_b = next(n for n in sorted(alive) if n != majority_leader)
        stop(follower_b)
        solo = majority_leader
        solo_before = status(solo)
        event('two_followers_down_before', solo=solo, statuses={str(solo): solo_before})
        if solo_before['state'] != 'leader':
            raise AssertionError('sole survivor stepped down before minority proposal; '
                                 'cannot test minority leader acknowledgement')
        third = propose(solo, timeout_ms=9000)
        solo_after = status(solo)
        event('two_followers_down_propose', solo=solo, response=third,
              before=solo_before, after=solo_after)
        if third['kind'] == 'reply' and third['index'] > 0:
            raise AssertionError(f'sole voter was incorrectly acknowledged: {third}')
        if solo_after['commit'] != solo_before['commit']:
            raise AssertionError(f'commit advanced without a majority: '
                                 f'{solo_before} -> {solo_after}')
        time.sleep(1.5)
        solo_later = status(solo)
        event('two_followers_down_stability', solo=solo, status=solo_later)
        if solo_later['commit'] != solo_before['commit']:
            raise AssertionError('commit advanced later while two voters stayed down')

        start(follower_a)
        start(follower_b)
        all_after_restore = wait_converged(all_nodes, second['index'])
        event('restored_majority', statuses=all_after_restore,
              minority_result=third)

        old_leader = wait_leader(all_nodes)
        old_term = status(old_leader)['term']
        stop(old_leader)
        alive = all_nodes - {old_leader}
        new_leader = wait_leader(alive, seconds=60)
        new_term = status(new_leader)['term']
        event('leader_failover', old_leader=old_leader, old_term=old_term,
              new_leader=new_leader, new_term=new_term, statuses=statuses(alive))
        if new_leader == old_leader or new_term <= old_term:
            raise AssertionError('no higher-term leader emerged from the two surviving voters')
        fourth = propose(new_leader)
        event('new_leader_propose', leader=new_leader, response=fourth,
              statuses=statuses(alive))
        if fourth['kind'] != 'reply' or fourth['index'] <= second['index']:
            raise AssertionError(f'new leader did not acknowledge: {fourth}')
        wait_committed(alive, fourth['index'])
        start(old_leader)
        converged = wait_converged(all_nodes, fourth['index'], seconds=75)
        event('all_three_converged', statuses=converged)
        result.update(result='pass', first_index=first['index'],
                      one_down_index=second['index'],
                      no_quorum_response=third,
                      new_leader_index=fourth['index'],
                      final_statuses=converged)
    except Exception as exc:
        result.update(result='fail', error=repr(exc))
        event('failure', error=repr(exc), stopped=sorted(stopped))
        raise
    finally:
        recovery = {}
        for node in sorted(stopped):
            response = pg_ctl(node, '-l', str(ROOT / f'node{node}' / 'server.log'),
                              '-w', '-t', '90', 'start')
            recovery[str(node)] = response
        result['restore_attempts'] = recovery
        result['completed_at_utc'] = datetime.now(timezone.utc).isoformat()
        (out / 'result.json').write_text(json.dumps(result, indent=2,
                                                   sort_keys=True, default=str) + '\n')
        event('finally_restored', responses=recovery)
        print(out, flush=True)


if __name__ == '__main__':
    main()
