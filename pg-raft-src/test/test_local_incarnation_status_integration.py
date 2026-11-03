#!/usr/bin/env python3
"""Exercise the local RLI evidence SQL on one disposable v7 PostgreSQL node.

This checks readout and fail-closed diagnosis only. It does not admit a
replica or establish that the Raft membership protocol is complete.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess

import psycopg2


ROOT = Path('/work/scale-e2e-v7')
NODE = ROOT / 'node3'
PORT = 18634
GROUP = 9223372036854775000
WITNESS = NODE / 'pg_raft_local_incarnation.witness'
MARKER = ROOT / 'DISPOSABLE-SCALE-FIXTURE'
BIN = Path('/work/pg-install/bin')


def guard(run_id):
    if not re.fullmatch(r'[a-z0-9_]{1,32}', run_id):
        raise RuntimeError('invalid run ID')
    if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or
            not Path('/.dockerenv').is_file() or os.geteuid() == 0 or
            os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') != socket.gethostname() or
            ROOT.is_symlink() or NODE.is_symlink() or
            not MARKER.is_file() or MARKER.is_symlink() or
            MARKER.read_bytes() != b'SHARDPG DISPOSABLE SCALE TEST ONLY\n' or
            not NODE.is_dir() or NODE.stat().st_uid != os.geteuid() or
            WITNESS.is_symlink() or not WITNESS.is_file()):
        raise RuntimeError('refusing non-disposable or foreign PGDATA')
    evidence = ROOT / 'evidence' / f'local-incarnation-status-{run_id}'
    if evidence.exists() or evidence.is_symlink():
        raise RuntimeError('preserving existing evidence')
    return evidence


def sql(query, args=()):
    with psycopg2.connect(host='127.0.0.1', port=PORT, dbname='postgres',
                          user='postgres', connect_timeout=4) as conn:
        conn.autocommit = True
        with conn.cursor() as cursor:
            cursor.execute(query, args)
            return cursor.fetchone()[0]


def pg_ctl(*args):
    command = [str(BIN / 'pg_ctl'), '-D', str(NODE), *args]
    run = subprocess.run(command, text=True, capture_output=True, timeout=120)
    return {'command': command, 'returncode': run.returncode,
            'stdout': run.stdout, 'stderr': run.stderr}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--run-id', required=True)
    args = parser.parse_args()
    out = guard(args.run_id)
    actual = Path(sql('SHOW data_directory')).resolve(strict=True)
    if actual != NODE:
        raise RuntimeError(f'port {PORT} points to {actual}, not {NODE}')
    out.mkdir(mode=0o700)
    parked = out / 'witness.parked'
    result = {'test': 'local incarnation status SQL',
              'node': str(NODE), 'port': PORT,
              'started_at_utc': datetime.now(timezone.utc).isoformat(),
              'server_log': str(NODE / 'server.log'), 'steps': [],
              'result': 'running'}

    def step(name, **fields):
        event = {'name': name, **fields}
        result['steps'].append(event)
        with (out / 'events.jsonl').open('a') as stream:
            stream.write(json.dumps(event, sort_keys=True) + '\n')
            stream.flush()
            os.fsync(stream.fileno())

    def stop():
        response = pg_ctl('-m', 'fast', '-w', '-t', '60', 'stop')
        step('stop', response=response)
        if response['returncode'] != 0:
            raise RuntimeError('disposable node3 stop failed')

    def start():
        response = pg_ctl('-l', str(NODE / 'server.log'), '-w', '-t', '90', 'start')
        step('start', response=response)
        if response['returncode'] != 0:
            raise RuntimeError('disposable node3 start failed')

    try:
        privilege = sql("SELECT EXISTS (SELECT 1 FROM pg_proc p "
                        "CROSS JOIN LATERAL aclexplode(p.proacl) acl "
                        "WHERE p.oid = "
                        "'partdist.pg_raft_local_incarnation_status(bigint)'::regprocedure "
                        "AND acl.grantee = 0 AND acl.privilege_type = 'EXECUTE')")
        step('public_privilege', granted=privilege)
        assert privilege is False
        before = sql('SELECT partdist.pg_raft_local_incarnation_status(%s)', (GROUP,))
        step('initial_never_seen', value=before)
        assert before['status'] == 'never_seen' and before['group_id'] == GROUP
        assert before['node_id'] == 3 and before['cluster_uuid']
        original_sha = hashlib.sha256(WITNESS.read_bytes()).hexdigest()

        stop()
        start()
        after = sql('SELECT partdist.pg_raft_local_incarnation_status(%s)', (GROUP,))
        step('normal_restart', value=after)
        assert after == before

        stop()
        WITNESS.rename(parked)
        step('witness_parked', sha256=original_sha, parked=str(parked))
        start()
        try:
            sql('SELECT partdist.pg_raft_local_incarnation_status(%s)', (GROUP,))
        except psycopg2.Error as error:
            step('missing_witness_refused', sqlstate=error.pgcode,
                 message=str(error).strip()[:1000])
            assert error.pgcode in ('58030', 'XX001'), error.pgcode
        else:
            raise AssertionError('missing witness was silently accepted')

        stop()
        if WITNESS.exists():
            raise RuntimeError('unexpected witness replacement appeared')
        parked.rename(WITNESS)
        step('exact_test_component_restored', sha256=hashlib.sha256(WITNESS.read_bytes()).hexdigest())
        start()
        recovered = sql('SELECT partdist.pg_raft_local_incarnation_status(%s)', (GROUP,))
        step('exact_component_retry', value=recovered)
        assert recovered == before and hashlib.sha256(WITNESS.read_bytes()).hexdigest() == original_sha
        result['result'] = 'pass'
    except Exception as error:
        result['result'] = 'fail'
        result['error'] = repr(error)
        raise
    finally:
        # Restore only the one component this test parked, then restart only
        # this disposable node if it is down. Never touch a foreign PGDATA.
        if parked.exists() and not WITNESS.exists():
            if pg_ctl('status')['returncode'] == 0:
                stop()
            parked.rename(WITNESS)
            step('finally_restore_witness', sha256=hashlib.sha256(WITNESS.read_bytes()).hexdigest())
        probe = pg_ctl('status')
        if probe['returncode'] != 0:
            step('finally_restart', response=pg_ctl('-l', str(NODE / 'server.log'),
                                                    '-w', '-t', '90', 'start'))
        result['completed_at_utc'] = datetime.now(timezone.utc).isoformat()
        (out / 'result.json').write_text(json.dumps(result, indent=2, sort_keys=True) + '\n')
        print(out, flush=True)


if __name__ == '__main__':
    main()
