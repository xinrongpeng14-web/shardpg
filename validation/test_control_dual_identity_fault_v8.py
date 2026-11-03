#!/usr/bin/env python3
"""Lose control hardstate and local-incarnation witness together in disposable v8.

This checks a process restart and deliberate local file loss, not power loss.
Original bytes, first-failure observations, and server log tails are retained.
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
import time

import psycopg2

from test_control_identity_fault_v8 import (
    BIN, MARKER, PORT, ROOT, connect, file_info, node_files, pg_ctl,
    propose, query, status, statuses, sync_file, wait_committed,
    wait_converged, wait_leader,
)
from test_control_hardstate_fault_v8 import hardstate_fields, peer_vote


FILES = ('pg_raft_hardstate', 'pg_raft_local_incarnation.witness')
HISTORY = ('pg_raft_local_incarnation.history', 'pg_raft_seen',
           'pg_raft_seen_index.experimental', 'pg_raft_durable_log.0')


def guard(run_id):
    if not re.fullmatch(r'[a-z0-9_]{1,32}', run_id):
        raise RuntimeError('run ID must match [a-z0-9_]{1,32}')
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
        for name in FILES + HISTORY:
            path = data / name
            if path.is_symlink() or not path.is_file() or path.stat().st_uid != os.geteuid():
                raise RuntimeError(f'untrusted node{node} {name}')
    if not (BIN / 'pg_ctl').is_file() or not os.access(BIN / 'pg_ctl', os.X_OK):
        raise RuntimeError('missing test pg_ctl')
    out = evidence / f'control-dual-identity-{run_id}'
    if out.exists() or out.is_symlink():
        raise RuntimeError(f'preserving existing evidence: {out}')
    return out


def vote_attempt(victim, sender, term):
    cluster = query(victim, 'SELECT partdist.pg_raft_cluster_uuid()')[0][0]
    with closing(connect(victim)) as conn, conn.cursor() as cur:
        cur.execute('SELECT partdist.pg_raft_peer_hello('
                    "decode(%s,'hex'), ARRAY[1,2,3], %s, %s)",
                    (cluster.replace('-', ''), sender, victim))
        hello = bool(cur.fetchone()[0])
        cur.execute('SELECT partdist.pg_raft_rpc(%s)',
                    (f'RV {term} {sender} 9223372036854775807 '
                     '9223372036854775807 0',))
        return {'hello': hello, 'vote': str(cur.fetchone()[0])}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    args = parser.parse_args()
    out = guard(args.run_id)
    for node in PORT:
        actual = Path(query(node, 'SHOW data_directory')[0][0]).resolve(strict=True)
        if actual != ROOT / f'node{node}':
            raise RuntimeError(f'port {PORT[node]} points to foreign PGDATA {actual}')
    out.mkdir(mode=0o700)
    events_path = out / 'events.jsonl'
    result = {'fixture': str(ROOT), 'run_id': args.run_id,
              'result': 'running', 'started_at_utc': datetime.now(timezone.utc).isoformat(),
              'server_logs': {str(n): str(ROOT / f'node{n}' / 'server.log') for n in PORT}}
    victim = None
    stopped = set()
    missing = set()
    backups = {}
    original_hashes = {}

    def event(step, **fields):
        item = {'at_utc': datetime.now(timezone.utc).isoformat(), 'step': step,
                **fields, 'files': {str(n): node_files(n) for n in PORT}}
        with events_path.open('a') as stream:
            stream.write(json.dumps(item, sort_keys=True, default=str) + '\n')
            stream.flush()
            os.fsync(stream.fileno())

    def stop(node):
        response = pg_ctl(node, '-m', 'fast', '-w', '-t', '60', 'stop')
        event('stop_node', node=node, response=response)
        if response['rc'] != 0:
            raise RuntimeError(f'disposable node{node} stop failed: {response}')
        stopped.add(node)

    def start(node, allow_fail=False):
        response = pg_ctl(node, '-l', str(ROOT / f'node{node}' / 'server.log'),
                          '-w', '-t', '90', 'start')
        event('start_node', node=node, response=response)
        if response['rc'] == 0:
            stopped.discard(node)
            return True
        if not allow_fail:
            raise RuntimeError(f'disposable node{node} start failed: {response}')
        return False

    def restore(name):
        if name not in missing:
            return
        if pg_ctl(victim, 'status')['rc'] == 0:
            stop(victim)
        target = ROOT / f'node{victim}' / name
        if target.exists() or target.is_symlink():
            preserved = out / (name + '.faulted_after_restart')
            if preserved.exists() or preserved.is_symlink():
                raise RuntimeError('faulted file preservation target exists')
            os.replace(target, preserved)
            event('unexpected_faulted_file_preserved', name=name, path=str(preserved))
        tmp = target.with_name(name + '.dual-test-restore')
        if tmp.exists() or tmp.is_symlink():
            raise RuntimeError('unexpected restore temporary file')
        shutil.copyfile(backups[name], tmp)
        os.chmod(tmp, 0o600)
        sync_file(tmp)
        os.replace(tmp, target)
        sync_file(target)
        if hashlib.sha256(target.read_bytes()).hexdigest() != original_hashes[name]:
            raise AssertionError(f'{name} was not restored byte-for-byte')
        missing.remove(name)
        event('exact_component_restored', name=name, sha256=original_hashes[name])

    try:
        all_nodes = {1, 2, 3}
        leader = wait_leader(all_nodes)
        wait_converged(all_nodes, status(leader)['commit'])
        leader = wait_leader(all_nodes)
        victim = next(n for n in sorted(all_nodes, reverse=True) if n != leader)
        healthy = all_nodes - {victim}
        initial = statuses(all_nodes)
        if any(row['last'] != row['commit'] for row in initial.values()):
            raise RuntimeError('control fixture has uncommitted tail before fault')
        hardstate = ROOT / f'node{victim}' / FILES[0]
        before = hardstate_fields(hardstate)
        candidate_a = before['vote']
        if candidate_a not in healthy:
            candidate_a = leader
            seed_term = max(row['term'] for row in initial.values()) + 100
            seeded = peer_vote(victim, candidate_a, seed_term)
            event('seed_real_durable_vote', term=seed_term,
                  candidate=candidate_a, response=seeded)
            if not seeded['hello'] or seeded['vote'] != f'{seed_term} 1':
                raise AssertionError(f'could not seed a durable control vote: {seeded}')
            before = hardstate_fields(hardstate)
            if before['term'] != seed_term or before['vote'] != candidate_a:
                raise AssertionError('seeded vote not durable in hardstate bytes')
        candidate_b = next(n for n in sorted(healthy) if n != candidate_a)
        stop(victim)
        original = hardstate_fields(hardstate)
        if original['vote'] != candidate_a:
            raise AssertionError('durable vote changed before fault injection')
        history_before = {name: file_info(ROOT / f'node{victim}' / name)
                          for name in HISTORY}
        event('voted_history_before', leader=leader, victim=victim,
              statuses=initial, original_vote=original, history=history_before)
        for name in FILES:
            target = ROOT / f'node{victim}' / name
            backup = out / ('original_' + name)
            shutil.copyfile(target, backup)
            os.chmod(backup, 0o600)
            sync_file(backup)
            original_hashes[name] = hashlib.sha256(target.read_bytes()).hexdigest()
            if hashlib.sha256(backup.read_bytes()).hexdigest() != original_hashes[name]:
                raise AssertionError(f'{name} backup changed during capture')
            backups[name] = backup
        for name in FILES:
            target = ROOT / f'node{victim}' / name
            target.unlink()
            missing.add(name)
        directory = os.open(ROOT / f'node{victim}', os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        event('both_components_missing', original_hashes=original_hashes,
              original_vote=original)
        started = start(victim, allow_fail=True)
        if started:
            both = status(victim)
            event('both_missing_status', status=both)
            if both['state'] not in ('identity_unavailable', 'hardstate_error'):
                raise AssertionError(f'missing hardstate+witness entered a live group: {both}')
            # A fenced group may deliberately hide its durable history and
            # report zero volatile counters. Zero is not a new-group proof;
            # no vote, no file recreation and unchanged retained history are.
            if (both['term'] > original['term'] or
                    both['commit'] > initial[str(victim)]['commit'] or
                    both['last'] > initial[str(victim)]['last']):
                raise AssertionError(f'missing components advanced fenced group: {both}')
            attempt = vote_attempt(victim, candidate_b, original['term'])
            event('both_missing_same_term_alternate_vote', response=attempt,
                  original_vote=original)
            if re.fullmatch(r'[0-9]+ 1', attempt['vote']):
                raise AssertionError(f'missing hardstate+witness granted a duplicate vote: {attempt}')
            if status(victim)['commit'] > initial[str(victim)]['commit']:
                raise AssertionError('faulted voter advanced control commit')
        majority_leader = wait_leader(healthy, seconds=60)
        majority = propose(majority_leader)
        event('healthy_majority_propose', leader=majority_leader,
              response=majority, statuses=statuses(healthy))
        if majority['kind'] != 'reply' or majority['index'] <= initial[str(leader)]['commit']:
            raise AssertionError(f'healthy majority did not commit: {majority}')
        wait_committed(healthy, majority['index'])
        if started:
            current = status(victim)
            event('faulted_after_majority_commit', status=current)
            if current['commit'] > initial[str(victim)]['commit']:
                raise AssertionError('faulted voter applied the majority commit')
            if any((ROOT / f'node{victim}' / name).exists() for name in FILES):
                raise AssertionError('missing component was silently recreated')
            history_after = {name: file_info(ROOT / f'node{victim}' / name)
                             for name in HISTORY}
            event('voted_history_after_fault', history=history_after)
            for name in HISTORY:
                if history_after[name].get('sha256') != history_before[name].get('sha256'):
                    raise AssertionError(f'faulted voter changed {name}')
        restore('pg_raft_local_incarnation.witness')
        event('witness_only_restored', hardstate_missing=True)
        start(victim)
        witness_only = status(victim)
        event('witness_only_status', status=witness_only)
        if witness_only['state'] != 'hardstate_error':
            raise AssertionError(f'witness-only recovery was not hardstate_error: {witness_only}')
        if (witness_only['term'] > original['term'] or
                witness_only['commit'] > initial[str(victim)]['commit']):
            raise AssertionError(f'witness-only recovery advanced fenced group: {witness_only}')
        attempt = vote_attempt(victim, candidate_b, original['term'])
        event('witness_only_same_term_alternate_vote', response=attempt)
        if re.fullmatch(r'[0-9]+ 1', attempt['vote']):
            raise AssertionError(f'witness-only voter granted duplicate vote: {attempt}')
        if (ROOT / f'node{victim}' / 'pg_raft_hardstate').exists():
            raise AssertionError('hardstate was silently recreated after witness restoration')
        restore('pg_raft_hardstate')
        start(victim)
        converged = wait_converged(all_nodes, majority['index'])
        event('exact_restore_converged', statuses=converged)
        post_leader = wait_leader(all_nodes)
        post = propose(post_leader)
        event('post_restore_propose', leader=post_leader, response=post,
              statuses=statuses(all_nodes))
        if post['kind'] != 'reply' or post['index'] <= majority['index']:
            raise AssertionError(f'control group did not commit after exact restore: {post}')
        wait_committed(all_nodes, post['index'])
        result.update(result='pass', victim=victim, original_vote=original,
                      healthy_majority_index=majority['index'],
                      post_restore_index=post['index'], final_statuses=statuses(all_nodes))
    except Exception as error:
        result.update(result='fail', error=repr(error), victim=victim)
        event('failure', error=repr(error), victim=victim)
        raise
    finally:
        recovery = {}
        if victim is not None:
            for name in list(missing):
                try:
                    restore(name)
                except Exception as error:
                    recovery[name] = repr(error)
        for node in sorted(stopped):
            recovery[str(node)] = pg_ctl(
                node, '-l', str(ROOT / f'node{node}' / 'server.log'),
                '-w', '-t', '90', 'start')
        for node in PORT:
            log = ROOT / f'node{node}' / 'server.log'
            if log.is_file() and not log.is_symlink():
                (out / f'node{node}_server_tail.log').write_bytes(log.read_bytes()[-262144:])
        result['recovery_attempts'] = recovery
        result['completed_at_utc'] = datetime.now(timezone.utc).isoformat()
        with (out / 'result.json').open('x') as stream:
            stream.write(json.dumps(result, indent=2, sort_keys=True, default=str) + '\n')
            stream.flush()
            os.fsync(stream.fileno())
        event('finally_recovery', responses=recovery)
        print(out, flush=True)


if __name__ == '__main__':
    main()
