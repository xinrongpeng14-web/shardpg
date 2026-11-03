#!/usr/bin/env python3
"""Verify a prepared node remains outside the control voting configuration."""
from __future__ import annotations

import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
import traceback


ROOT = Path('/work/scale-e2e-v8')
EVIDENCE = ROOT / 'evidence' / 'prepared-node47-nonvoter-r1.json'
PG_BIN = Path('/work/pg-install/bin')


def main() -> int:
    if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or
            os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') != socket.gethostname() or
            not Path('/.dockerenv').is_file() or os.geteuid() == 0 or
            ROOT.parent != Path('/work') or
            (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_bytes() !=
            b'SHARDPG DISPOSABLE SCALE TEST ONLY\n' or EVIDENCE.exists()):
        raise RuntimeError('not the marked disposable container or evidence already exists')
    for path in (ROOT, ROOT / 'node1', ROOT / 'node47', ROOT / 'evidence', PG_BIN):
        if not path.is_dir() or any(p.is_symlink() for p in (path, *path.parents)):
            raise RuntimeError(f'unsafe test path: {path}')
    if (ROOT / 'node47').stat().st_uid != os.geteuid():
        raise RuntimeError('node47 PGDATA is not owned by the test OS user')
    result = {'passed': False, 'events': []}

    def q(port: int, statement: str) -> tuple[int, str, str]:
        env = dict(os.environ, PGHOST='127.0.0.1', PGPORT=str(port),
                   PGUSER='postgres', PGDATABASE='postgres',
                   PGPASSFILE=str(ROOT / 'node47.pgpass'))
        run = subprocess.run([str(PG_BIN / 'psql'), '-X', '-qAt',
                              '-v', 'ON_ERROR_STOP=1', '-c', statement],
                             env=env, capture_output=True, text=True, timeout=25)
        event = {'port': port, 'sql': statement, 'exit': run.returncode,
                 'stdout': run.stdout.strip(), 'stderr': run.stderr.strip()}
        result['events'].append(event)
        return run.returncode, event['stdout'], event['stderr']

    def value(port: int, statement: str) -> str:
        rc, out, err = q(port, statement)
        if rc:
            raise AssertionError(f'SQL failed on port {port}: {err}')
        return out

    try:
        if value(18747, 'SHOW data_directory') != str(ROOT / 'node47'):
            raise AssertionError('node47 connection did not reach its marked PGDATA')
        if value(18732, 'SHOW data_directory') != str(ROOT / 'node1'):
            raise AssertionError('coordinator connection did not reach its marked PGDATA')
        if value(18747, 'SHOW pg_raft.node_id') != '47':
            raise AssertionError('prepared node ID is not 47')
        if value(18747, 'SELECT partdist.pg_raft_bootstrap_voters()') != '1,2,3':
            raise AssertionError('prepared node has a different immutable genesis voter list')
        if value(18732, 'SELECT partdist.pg_raft_bootstrap_voters()') != '1,2,3':
            raise AssertionError('coordinator genesis voter list changed')
        if value(18732, 'SELECT count(*) FROM partdist.node_map WHERE node_id=47') != '0':
            raise AssertionError('prepared node is already registered in coordinator node_map')
        if value(18732, 'SELECT count(*) FROM pg_catalog.pg_dist_node WHERE nodeport=18747') != '0':
            raise AssertionError('prepared node is already registered in Citus')

        before = json.loads(value(18732,
            'SELECT coalesce(json_agg(row_to_json(s)),\'[]\'::json)::text '
            'FROM partdist.pg_raft_group_status() s WHERE group_id=0'))
        if len(before) != 1 or before[0]['cluster_size'] != 3:
            raise AssertionError(f'control group is not the three-voter group: {before}')
        local_before = json.loads(value(18747,
            'SELECT coalesce(json_agg(row_to_json(s)),\'[]\'::json)::text '
            'FROM partdist.pg_raft_group_status() s WHERE group_id=0'))
        timeout_ms = int(value(18747, 'SHOW pg_raft.election_timeout_ms'))
        wait_seconds = max(5.0, 3 * timeout_ms / 1000.0)
        time.sleep(wait_seconds)
        result['waited_seconds'] = wait_seconds
        local_after = json.loads(value(18747,
            'SELECT coalesce(json_agg(row_to_json(s)),\'[]\'::json)::text '
            'FROM partdist.pg_raft_group_status() s WHERE group_id=0'))
        if any(row['state'] == 'leader' or row['leader_node_id'] == 47
               for row in local_after):
            raise AssertionError(f'prepared node elected itself: {local_after}')
        for kind in ('PV', 'RV'):
            rc, out, err = q(18747,
                f"SELECT partdist.pg_raft_rpc('{kind} 1000000 47 0 0 0')")
            if rc == 0 and (not out or out.split()[-1] != '0'):
                raise AssertionError(f'prepared nonvoter granted {kind}: {out}')
            if rc != 0 and not err:
                raise AssertionError(f'{kind} failed without a diagnostic')
        after = json.loads(value(18732,
            'SELECT coalesce(json_agg(row_to_json(s)),\'[]\'::json)::text '
            'FROM partdist.pg_raft_group_status() s WHERE group_id=0'))
        if len(after) != 1 or after[0]['cluster_size'] != 3:
            raise AssertionError(f'control group voter count changed: {after}')
        result['control_before'] = before
        result['control_after'] = after
        result['prepared_before'] = local_before
        result['prepared_after'] = local_after
        result['passed'] = True
        return 0
    except Exception as exc:
        result['failure'] = {'message': str(exc), 'traceback': traceback.format_exc()}
        return 1
    finally:
        EVIDENCE.write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')


if __name__ == '__main__':
    sys.exit(main())
