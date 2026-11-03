#!/usr/bin/env python3
"""Check control admission after one local identity-file fault in disposable v8.

This is a process-restart and file-loss/corruption test. It is not a power-loss
test, data-group admission test, or member-change test. A missing/corrupt RLI
component must not be interpreted as an empty new history or earn a vote.
"""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import time

import psycopg2


ROOT = Path('/work/scale-e2e-v8')
MARKER = ROOT / 'DISPOSABLE-SCALE-FIXTURE'
BIN = Path('/work/pg-install/bin')
PORT = {1: 18732, 2: 18733, 3: 18734}
RLI_PREFIX = 'pg_raft_local_incarnation.'
RLI_COMPONENTS = ('lock', 'history', 'witness')
STATUS_SQL = ('SELECT state,current_term,leader_node_id,commit_index,'
              'last_applied,last_log_index FROM partdist.pg_raft_group_status() '
              'WHERE group_id=0')


def guard(run_id, component, fault):
    if not re.fullmatch(r'[a-z0-9_]{1,32}', run_id):
        raise RuntimeError('run ID must match [a-z0-9_]{1,32}')
    if component not in RLI_COMPONENTS or fault not in ('missing', 'corrupt'):
        raise RuntimeError('unsupported fault target')
    if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or
            not Path('/.dockerenv').is_file() or os.geteuid() == 0 or
            os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') != socket.gethostname() or
            ROOT.is_symlink() or not ROOT.is_dir() or
            MARKER.is_symlink() or not MARKER.is_file() or
            MARKER.read_bytes() != b'SHARDPG DISPOSABLE SCALE TEST ONLY\n'):
        raise RuntimeError('refusing unmarked or foreign Docker fixture')
    evidence = ROOT / 'evidence'
    if evidence.is_symlink() or not evidence.is_dir() or evidence.stat().st_uid != os.geteuid():
        raise RuntimeError('untrusted evidence directory')
    for node in PORT:
        data = ROOT / f'node{node}'
        if data.is_symlink() or not data.is_dir() or data.stat().st_uid != os.geteuid():
            raise RuntimeError(f'untrusted node{node} PGDATA')
        for part in RLI_COMPONENTS:
            path = data / (RLI_PREFIX + part)
            if path.is_symlink() or not path.is_file() or path.stat().st_uid != os.geteuid():
                raise RuntimeError(f'untrusted node{node} {part} component')
    if not (BIN / 'pg_ctl').is_file() or not os.access(BIN / 'pg_ctl', os.X_OK):
        raise RuntimeError('missing test pg_ctl')
    out = evidence / f'control-identity-{run_id}'
    if out.exists() or out.is_symlink():
        raise RuntimeError(f'preserving existing evidence: {out}')
    return out


def connect(node):
    conn = psycopg2.connect(host='127.0.0.1', port=PORT[node],
                            dbname='postgres', user='postgres', connect_timeout=4)
    conn.autocommit = True
    return conn


def query(node, sql, params=()):
    with closing(connect(node)) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall() if cur.description else []


def status(node):
    rows = query(node, STATUS_SQL)
    if len(rows) != 1:
        raise RuntimeError(f'node{node} lacks a unique control group: {rows!r}')
    state, term, leader, commit, applied, last = rows[0]
    return {'state': state, 'term': int(term), 'leader': int(leader or 0),
            'commit': int(commit), 'applied': int(applied), 'last': int(last)}


def statuses(nodes):
    return {str(node): status(node) for node in sorted(nodes)}


def wait_for(predicate, seconds, label):
    until = time.monotonic() + seconds
    last_error = None
    while time.monotonic() < until:
        try:
            result = predicate()
            if result:
                return result
        except (psycopg2.Error, OSError, RuntimeError) as error:
            last_error = repr(error)
        time.sleep(.25)
    raise AssertionError(f'timed out waiting for {label}: {last_error}')


def unique_leader(nodes):
    rows = statuses(nodes)
    leaders = [int(node) for node, row in rows.items() if row['state'] == 'leader']
    if len(leaders) == 1 and all(row['leader'] == leaders[0] for row in rows.values()):
        return leaders[0]
    return None


def wait_leader(nodes, seconds=45):
    return wait_for(lambda: unique_leader(nodes), seconds,
                    f'unique leader on {sorted(nodes)}')


def wait_committed(nodes, index, seconds=60):
    def check():
        rows = statuses(nodes)
        return rows if all(row['commit'] >= index and row['applied'] >= index
                           for row in rows.values()) else None
    return wait_for(check, seconds, f'commit and apply >= {index} on {sorted(nodes)}')


def wait_converged(nodes, index, seconds=90):
    def check():
        rows = statuses(nodes)
        if (len({row['term'] for row in rows.values()}) == 1 and
                len({row['commit'] for row in rows.values()}) == 1 and
                all(row['commit'] >= index and row['applied'] >= index and
                    row['state'] in ('leader', 'follower') for row in rows.values())):
            return rows
        return None
    return wait_for(check, seconds, f'control convergence >= {index}')


def pg_ctl(node, *args):
    command = [str(BIN / 'pg_ctl'), '-D', str(ROOT / f'node{node}'), *args]
    run = subprocess.run(command, text=True, capture_output=True, timeout=120)
    return {'command': command, 'rc': run.returncode,
            'stdout': run.stdout, 'stderr': run.stderr}


def file_info(path):
    if path.is_symlink():
        return {'path': str(path), 'symlink': True}
    if not path.is_file():
        return {'path': str(path), 'exists': False}
    try:
        data = path.read_bytes()
    except OSError as error:
        return {'path': str(path), 'read_error': repr(error)}
    return {'path': str(path), 'exists': True, 'bytes': len(data),
            'sha256': hashlib.sha256(data).hexdigest()}


def node_files(node):
    data = ROOT / f'node{node}'
    return {name: file_info(data / name) for name in
            ('pg_raft_hardstate', 'pg_raft_durable_log.0',
             *(RLI_PREFIX + part for part in RLI_COMPONENTS))}


def propose(node, timeout_ms=12000):
    started = time.monotonic()
    try:
        with closing(connect(node)) as conn, conn.cursor() as cur:
            cur.execute('SET statement_timeout = %s', (timeout_ms,))
            cur.execute("SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")
            value = cur.fetchone()[0]
            return {'kind': 'reply', 'index': int(value),
                    'elapsed_ms': round((time.monotonic() - started) * 1000)}
    except psycopg2.Error as error:
        return {'kind': 'unknown' if error.pgcode in ('57014', '08006', '08003')
                else 'error', 'sqlstate': error.pgcode,
                'message': str(error).strip()[:1000],
                'elapsed_ms': round((time.monotonic() - started) * 1000)}


def peer_hello_and_vote(victim, sender, local_term):
    cluster = query(victim, 'SELECT partdist.pg_raft_cluster_uuid()')[0][0]
    cluster_hex = cluster.replace('-', '')
    with closing(connect(victim)) as conn, conn.cursor() as cur:
        cur.execute('SELECT partdist.pg_raft_peer_hello('
                    "decode(%s,'hex'), ARRAY[1,2,3], %s, %s)",
                    (cluster_hex, sender, victim))
        hello = bool(cur.fetchone()[0])
        # The handshake is backend-local. If it is wrongly accepted, stop
        # before sending a higher-term vote; the failure is already proven.
        if hello:
            return {'hello': True, 'vote': 'not_sent_wrongly_authorized'}
        cur.execute('SELECT partdist.pg_raft_rpc(%s)',
                    (f'RV {local_term + 10} {sender} 1000000 1000000 0',))
        return {'hello': False, 'vote': str(cur.fetchone()[0])}


def sync_file(path):
    with path.open('rb') as stream:
        os.fsync(stream.fileno())
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--component', choices=RLI_COMPONENTS, default='witness')
    parser.add_argument('--fault', choices=('missing', 'corrupt'), default='missing')
    args = parser.parse_args()
    out = guard(args.run_id, args.component, args.fault)
    for node in PORT:
        actual = Path(query(node, 'SHOW data_directory')[0][0]).resolve(strict=True)
        expected = ROOT / f'node{node}'
        if actual != expected:
            raise RuntimeError(f'port {PORT[node]} points to {actual}, not {expected}')
    out.mkdir(mode=0o700)
    events_path = out / 'events.jsonl'
    result = {'fixture': str(ROOT), 'run_id': args.run_id,
              'component': args.component, 'fault': args.fault,
              'server_logs': {str(n): str(ROOT / f'node{n}' / 'server.log') for n in PORT},
              'result': 'running', 'started_at_utc': datetime.now(timezone.utc).isoformat()}
    victim = None
    faulted = False
    stopped = set()
    original_sha = None
    backup = out / 'original_component'

    def event(step, **fields):
        item = {'at_utc': datetime.now(timezone.utc).isoformat(), 'step': step,
                **fields, 'files': {str(n): node_files(n) for n in PORT}}
        with events_path.open('a') as stream:
            stream.write(json.dumps(item, sort_keys=True, default=str) + '\n')
            stream.flush()
            os.fsync(stream.fileno())

    def stop(node):
        response = pg_ctl(node, '-m', 'fast', '-w', '-t', '60', 'stop')
        if response['rc'] == 0:
            stopped.add(node)
        event('stop_node', node=node, response=response)
        if response['rc'] != 0:
            raise RuntimeError(f'disposable node{node} stop failed: {response}')

    def start(node, allow_fail=False):
        response = pg_ctl(node, '-l', str(ROOT / f'node{node}' / 'server.log'),
                          '-w', '-t', '90', 'start')
        if response['rc'] == 0:
            stopped.discard(node)
        event('start_node', node=node, response=response)
        if response['rc'] != 0:
            if not allow_fail:
                raise RuntimeError(f'disposable node{node} start failed: {response}')
            return False
        return True

    def restore_component():
        nonlocal faulted
        if not faulted or victim is None:
            return
        component = ROOT / f'node{victim}' / (RLI_PREFIX + args.component)
        if pg_ctl(victim, 'status')['rc'] == 0:
            stop(victim)
        if component.exists() or component.is_symlink():
            unexpected = out / 'faulted_component_preserved'
            if unexpected.exists():
                raise RuntimeError('preserved component destination already exists')
            os.replace(component, unexpected)
            event('faulted_component_preserved', path=str(unexpected))
        restored = component.with_name(component.name + '.identity-test-restore')
        if restored.exists() or restored.is_symlink():
            raise RuntimeError('unexpected restore temporary file')
        shutil.copyfile(backup, restored)
        os.chmod(restored, 0o600)
        sync_file(restored)
        os.replace(restored, component)
        sync_file(component)
        actual_sha = hashlib.sha256(component.read_bytes()).hexdigest()
        if actual_sha != original_sha:
            raise AssertionError('restored component differs from exact pre-fault bytes')
        faulted = False
        event('exact_component_restored', node=victim, sha256=actual_sha)

    try:
        all_nodes = {1, 2, 3}
        leader = wait_leader(all_nodes)
        wait_converged(all_nodes, status(leader)['commit'])
        leader = wait_leader(all_nodes)
        victim = next(n for n in sorted(all_nodes, reverse=True) if n != leader)
        healthy = all_nodes - {victim}
        baseline = statuses(all_nodes)
        if any(row['last'] != row['commit'] for row in baseline.values()):
            raise RuntimeError('control fixture has uncommitted tail before fault injection')
        event('healthy_before', leader=leader, victim=victim, statuses=baseline)
        component = ROOT / f'node{victim}' / (RLI_PREFIX + args.component)
        stop(victim)
        hardstate_before = file_info(ROOT / f'node{victim}' / 'pg_raft_hardstate')
        journal_before = file_info(ROOT / f'node{victim}' / 'pg_raft_durable_log.0')
        if not hardstate_before.get('exists') or not journal_before.get('exists'):
            raise RuntimeError('control hardstate or durable journal is missing before injection')
        shutil.copyfile(component, backup)
        sync_file(backup)
        original_sha = hashlib.sha256(backup.read_bytes()).hexdigest()
        if original_sha != hashlib.sha256(component.read_bytes()).hexdigest():
            raise RuntimeError('identity file changed before fault injection')
        if args.fault == 'missing':
            component.unlink()
            faulted = True
        else:
            fault_candidate = out / 'corrupt_component_candidate'
            with fault_candidate.open('xb') as stream:
                stream.write(b'RLI-ONE-COMPONENT-FAULT\n')
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(fault_candidate, component)
            faulted = True
        directory = os.open(component.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        event('single_component_fault', victim=victim, component=args.component,
              fault=args.fault, original_sha256=original_sha)
        started = start(victim, allow_fail=True)
        victim_before = None
        if started:
            victim_before = status(victim)
            if (victim_before['term'] != baseline[str(victim)]['term'] or
                    victim_before['commit'] != baseline[str(victim)]['commit'] or
                    victim_before['last'] != baseline[str(victim)]['last']):
                raise AssertionError('faulted node advanced term/log during restart')
            if victim_before['state'] != 'identity_unavailable':
                raise AssertionError(
                    f'faulted node did not report identity fencing: {victim_before}')
            # The SQL diagnostic must fail even if PostgreSQL itself starts.
            try:
                query(victim, 'SELECT partdist.pg_raft_local_incarnation_status(%s)',
                      (9223372036854775000,))
            except psycopg2.Error as error:
                event('local_status_refused', sqlstate=error.pgcode,
                      message=str(error).strip()[:1000])
            else:
                raise AssertionError('damaged local incarnation store was accepted by SQL')
            peer = peer_hello_and_vote(victim, leader, victim_before['term'])
            event('fenced_peer_rpc', response=peer, status=victim_before)
            if peer['hello'] or peer['vote'] != '0 0':
                raise AssertionError(f'faulted node accepted a peer handshake or vote: {peer}')
            rejected = propose(victim, timeout_ms=4000)
            event('fenced_local_propose', response=rejected, status=status(victim))
            if rejected['kind'] == 'reply' and rejected['index'] > 0:
                raise AssertionError(f'faulted node acknowledged a proposal: {rejected}')

        healthy_leader = wait_leader(healthy)
        proposal = propose(healthy_leader)
        event('two_healthy_voters_propose', leader=healthy_leader,
              response=proposal, statuses=statuses(healthy))
        if proposal['kind'] != 'reply' or proposal['index'] <= baseline[str(leader)]['commit']:
            raise AssertionError(f'healthy majority did not commit: {proposal}')
        wait_committed(healthy, proposal['index'])
        if started:
            victim_after = status(victim)
            hardstate_after = file_info(ROOT / f'node{victim}' / 'pg_raft_hardstate')
            journal_after = file_info(ROOT / f'node{victim}' / 'pg_raft_durable_log.0')
            event('faulted_node_after_majority_commit', status=victim_after,
                  before=victim_before,
                  hardstate_before=hardstate_before, hardstate_after=hardstate_after,
                  journal_before=journal_before, journal_after=journal_after)
            if (victim_after['commit'] > victim_before['commit'] or
                    victim_after['last'] > victim_before['last'] or
                    victim_after['term'] != victim_before['term']):
                raise AssertionError('faulted node accepted control log/commit progress')
            if (hardstate_after.get('sha256') != hardstate_before['sha256'] or
                    journal_after.get('sha256') != journal_before['sha256']):
                raise AssertionError('faulted node changed control hardstate or journal')
        restore_component()
        start(victim)
        converged = wait_converged(all_nodes, proposal['index'])
        event('exact_restore_converged', statuses=converged)
        last_leader = wait_leader(all_nodes)
        final_proposal = propose(last_leader)
        event('post_restore_propose', leader=last_leader,
              response=final_proposal, statuses=statuses(all_nodes))
        if final_proposal['kind'] != 'reply' or final_proposal['index'] <= proposal['index']:
            raise AssertionError(f'post-restore proposal not acknowledged: {final_proposal}')
        wait_committed(all_nodes, final_proposal['index'])
        result.update(result='pass', victim=victim,
                      healthy_majority_index=proposal['index'],
                      restored_index=final_proposal['index'],
                      final_statuses=statuses(all_nodes))
    except Exception as error:
        result.update(result='fail', error=repr(error), victim=victim)
        event('failure', error=repr(error), victim=victim)
        raise
    finally:
        recovery = {}
        if faulted:
            try:
                restore_component()
            except Exception as error:
                recovery['restore_error'] = repr(error)
        for node in sorted(stopped):
            response = pg_ctl(node, '-l', str(ROOT / f'node{node}' / 'server.log'),
                              '-w', '-t', '90', 'start')
            recovery[str(node)] = response
        result['recovery_attempts'] = recovery
        result['completed_at_utc'] = datetime.now(timezone.utc).isoformat()
        with (out / 'result.json').open('x') as stream:
            stream.write(json.dumps(result, indent=2,
                                    sort_keys=True, default=str) + '\n')
            stream.flush()
            os.fsync(stream.fileno())
        event('finally_recovery', responses=recovery)
        print(out, flush=True)


if __name__ == '__main__':
    main()
