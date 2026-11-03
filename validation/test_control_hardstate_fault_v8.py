#!/usr/bin/env python3
"""Fence a v8 control voter after its hardstate alone is lost or damaged.

This test uses only the marked, disposable v8 PGDATA inside the dedicated
container. It verifies process-restart recovery, not power-loss durability.
The original file and first fault evidence remain in a new evidence directory.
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
import struct

import psycopg2

from test_control_identity_fault_v8 import (
    BIN, MARKER, PORT, ROOT, connect, file_info, node_files, pg_ctl,
    propose, query, status, statuses, sync_file, wait_committed,
    wait_converged, wait_leader,
)


HARDSTATE_NAME = 'pg_raft_hardstate'
HARDSTATE_MAGIC = 0x52484654


def guard(run_id, fault):
    if not re.fullmatch(r'[a-z0-9_]{1,32}', run_id):
        raise RuntimeError('run ID must match [a-z0-9_]{1,32}')
    if fault not in ('missing', 'corrupt'):
        raise RuntimeError('unsupported hardstate fault')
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
        hardstate = data / HARDSTATE_NAME
        if (data.is_symlink() or not data.is_dir() or
                data.stat().st_uid != os.geteuid() or
                hardstate.is_symlink() or not hardstate.is_file() or
                hardstate.stat().st_uid != os.geteuid()):
            raise RuntimeError(f'untrusted node{node} PGDATA or hardstate')
    if not (BIN / 'pg_ctl').is_file() or not os.access(BIN / 'pg_ctl', os.X_OK):
        raise RuntimeError('missing test pg_ctl')
    out = evidence / f'control-hardstate-{run_id}'
    if out.exists() or out.is_symlink():
        raise RuntimeError(f'preserving existing evidence: {out}')
    return out


def hardstate_fields(path):
    data = path.read_bytes()
    if len(data) != 56:
        raise AssertionError(f'hardstate is not the expected v3 56-byte file: {path}')
    magic, version, term, vote = struct.unpack_from('=IIqi', data)
    if magic != HARDSTATE_MAGIC or version != 3 or term <= 0:
        raise AssertionError(f'hardstate header invalid: {(magic, version, term, vote)}')
    return {'term': term, 'vote': vote, 'sha256': hashlib.sha256(data).hexdigest(),
            'bytes': len(data)}


def peer_vote(victim, sender, term):
    cluster = query(victim, 'SELECT partdist.pg_raft_cluster_uuid()')[0][0]
    cluster_hex = cluster.replace('-', '')
    with closing(connect(victim)) as conn, conn.cursor() as cur:
        cur.execute('SELECT partdist.pg_raft_peer_hello('
                    "decode(%s,'hex'), ARRAY[1,2,3], %s, %s)",
                    (cluster_hex, sender, victim))
        hello = bool(cur.fetchone()[0])
        if not hello:
            return {'hello': False, 'vote': 'not_sent'}
        cur.execute('SELECT partdist.pg_raft_rpc(%s)',
                    (f'RV {term} {sender} 9223372036854775807 '
                     '9223372036854775807 0',))
        return {'hello': True, 'vote': str(cur.fetchone()[0])}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--fault', choices=('missing', 'corrupt'),
                        default='missing')
    args = parser.parse_args()
    out = guard(args.run_id, args.fault)
    for node in PORT:
        actual = Path(query(node, 'SHOW data_directory')[0][0]).resolve(strict=True)
        if actual != ROOT / f'node{node}':
            raise RuntimeError(f'port {PORT[node]} points to foreign PGDATA {actual}')
    out.mkdir(mode=0o700)
    result = {'fixture': str(ROOT), 'run_id': args.run_id,
              'fault': args.fault, 'result': 'running',
              'started_at_utc': datetime.now(timezone.utc).isoformat(),
              'server_logs': {str(n): str(ROOT / f'node{n}' / 'server.log')
                              for n in PORT}}
    events_path = out / 'events.jsonl'
    victim = None
    stopped = set()
    faulted = False
    original_sha = None
    backup = out / 'original_hardstate'

    def event(step, **fields):
        item = {'at_utc': datetime.now(timezone.utc).isoformat(),
                'step': step, **fields,
                'files': {str(n): node_files(n) for n in PORT}}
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

    def restore_exact():
        nonlocal faulted
        if not faulted or victim is None:
            return
        target = ROOT / f'node{victim}' / HARDSTATE_NAME
        if pg_ctl(victim, 'status')['rc'] == 0:
            stop(victim)
        if target.exists() or target.is_symlink():
            preserved = out / 'faulted_hardstate_preserved'
            if preserved.exists():
                raise RuntimeError('fault evidence destination already exists')
            os.replace(target, preserved)
            event('faulted_hardstate_preserved', path=str(preserved))
        tmp = target.with_name(HARDSTATE_NAME + '.v8-test-restore')
        if tmp.exists() or tmp.is_symlink():
            raise RuntimeError('unexpected hardstate restore temporary file')
        shutil.copyfile(backup, tmp)
        os.chmod(tmp, 0o600)
        sync_file(tmp)
        os.replace(tmp, target)
        sync_file(target)
        actual_sha = hashlib.sha256(target.read_bytes()).hexdigest()
        if actual_sha != original_sha:
            raise AssertionError('restored hardstate differs from exact original')
        faulted = False
        event('exact_hardstate_restored', node=victim, sha256=actual_sha)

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
        target = ROOT / f'node{victim}' / HARDSTATE_NAME
        preseed = hardstate_fields(target)
        event('healthy_before', leader=leader, victim=victim,
              statuses=initial, hardstate=preseed)

        # An existing durable vote suffices. If this follower has no vote in
        # its current term, seed one with a genuine authenticated RV RPC, then
        # stop it immediately so its original term/vote cannot drift.
        candidate_a = preseed['vote']
        if candidate_a not in healthy:
            candidate_a = leader
            seed_term = max(row['term'] for row in initial.values()) + 100
            seeded = peer_vote(victim, candidate_a, seed_term)
            event('seed_durable_vote', term=seed_term, candidate=candidate_a,
                  response=seeded)
            if not seeded['hello'] or seeded['vote'] != f'{seed_term} 1':
                raise AssertionError(f'could not seed a durable real vote: {seeded}')
            preseed = hardstate_fields(target)
            if preseed['term'] != seed_term or preseed['vote'] != candidate_a:
                raise AssertionError('seeded vote not present in hardstate bytes')
        candidate_b = next(n for n in sorted(healthy) if n != candidate_a)
        stop(victim)
        original = hardstate_fields(target)
        if original['vote'] != candidate_a:
            raise AssertionError('vote changed before fault injection')
        shutil.copyfile(target, backup)
        os.chmod(backup, 0o600)
        sync_file(backup)
        original_sha = original['sha256']
        if hardstate_fields(backup) != original:
            raise AssertionError('hardstate changed during backup')
        if args.fault == 'missing':
            target.unlink()
        else:
            candidate = out / 'corrupt_hardstate_candidate'
            with candidate.open('xb') as stream:
                stream.write(b'HARDSTATE-ONE-COMPONENT-FAULT\n')
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(candidate, target)
        faulted = True
        directory = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        event('single_hardstate_fault', victim=victim, original=original)

        started = start(victim, allow_fail=True)
        if started:
            fenced = status(victim)
            event('faulted_status', status=fenced)
            if fenced['state'] != 'hardstate_error':
                raise AssertionError(f'missing/corrupt hardstate was not fenced: {fenced}')
            for term, candidate in ((original['term'], candidate_b),
                                    (original['term'] + 1, candidate_a)):
                response = peer_vote(victim, candidate, term)
                event('fenced_vote_attempt', term=term, candidate=candidate,
                      response=response)
                if re.fullmatch(r'[0-9]+ 1', response['vote']):
                    raise AssertionError(f'faulted node granted a vote: {response}')
            local = propose(victim, timeout_ms=4000)
            event('fenced_local_propose', response=local)
            if local['kind'] == 'reply' and local['index'] > 0:
                raise AssertionError('faulted node acknowledged a local proposal')
            if status(victim)['state'] != 'hardstate_error':
                raise AssertionError('hardstate fault did not remain fenced')
            current = file_info(target)
            if args.fault == 'missing' and current.get('exists'):
                raise AssertionError('missing hardstate was silently recreated')
            if args.fault == 'corrupt' and current.get('sha256') == original_sha:
                raise AssertionError('corrupt hardstate was silently repaired')

        majority_leader = wait_leader(healthy, seconds=60)
        majority = propose(majority_leader)
        event('healthy_majority_propose', leader=majority_leader,
              response=majority, statuses=statuses(healthy))
        if majority['kind'] != 'reply' or majority['index'] <= initial[str(leader)]['commit']:
            raise AssertionError(f'healthy majority could not commit: {majority}')
        wait_committed(healthy, majority['index'])
        restore_exact()
        start(victim)
        converged = wait_converged(all_nodes, majority['index'])
        event('exact_restore_converged', statuses=converged)
        final_leader = wait_leader(all_nodes)
        final = propose(final_leader)
        event('post_restore_propose', leader=final_leader,
              response=final, statuses=statuses(all_nodes))
        if final['kind'] != 'reply' or final['index'] <= majority['index']:
            raise AssertionError(f'post-restore proposal was not committed: {final}')
        wait_committed(all_nodes, final['index'])
        result.update(result='pass', victim=victim, original_vote=original,
                      majority_index=majority['index'], restored_index=final['index'],
                      final_statuses=statuses(all_nodes))
    except Exception as error:
        result.update(result='fail', error=repr(error), victim=victim)
        event('failure', error=repr(error), victim=victim)
        raise
    finally:
        recovery = {}
        if faulted:
            try:
                restore_exact()
            except Exception as error:
                recovery['restore_error'] = repr(error)
        for node in sorted(stopped):
            recovery[str(node)] = pg_ctl(
                node, '-l', str(ROOT / f'node{node}' / 'server.log'),
                '-w', '-t', '90', 'start')
        result['recovery_attempts'] = recovery
        result['completed_at_utc'] = datetime.now(timezone.utc).isoformat()
        with (out / 'result.json').open('x') as stream:
            stream.write(json.dumps(result, indent=2, sort_keys=True,
                                    default=str) + '\n')


if __name__ == '__main__':
    main()
