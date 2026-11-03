#!/usr/bin/env python3
"""Inject a resolve-intent write denial in a synthetic v8 partition directory."""
from __future__ import annotations

import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import traceback


ROOT = Path('/work/scale-e2e-v8')
NODE = ROOT / 'node47'
EVIDENCE = ROOT / 'evidence' / 'partwal-conflict-resolve-io-r1.json'
BIN = Path('/work/pg-install/bin')


def main() -> int:
    if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or
            os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') != socket.gethostname() or
            not Path('/.dockerenv').is_file() or os.geteuid() == 0 or
            ROOT.parent != Path('/work') or EVIDENCE.exists() or
            (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_bytes() !=
            b'SHARDPG DISPOSABLE SCALE TEST ONLY\n'):
        raise RuntimeError('not the selected disposable fixture')
    for path in (ROOT, NODE, ROOT / 'evidence', BIN):
        if not path.is_dir() or any(p.is_symlink() for p in (path, *path.parents)):
            raise RuntimeError(f'unsafe fixture path: {path}')
    if NODE.stat().st_uid != os.geteuid():
        raise RuntimeError('PGDATA owner mismatch')
    result: dict = {'passed': False, 'events': [],
                    'injection': 'chmod 0500 only on a new synthetic partition directory'}
    events: list[dict] = result['events']
    env = dict(os.environ, PGHOST='127.0.0.1', PGPORT='18747',
               PGUSER='postgres', PGDATABASE='postgres',
               PGPASSFILE=str(ROOT / 'node47.pgpass'))
    directory: Path | None = None
    old_mode: int | None = None

    def sql(statement: str, error: str | None = None) -> str:
        run = subprocess.run([str(BIN / 'psql'), '-X', '-qAt',
                              '-v', 'ON_ERROR_STOP=1', '-c', statement],
                             env=env, capture_output=True, text=True, timeout=60)
        event = {'sql': statement, 'exit': run.returncode,
                 'stdout': run.stdout.strip(), 'stderr': run.stderr.strip()}
        events.append(event)
        if error is None and run.returncode:
            raise AssertionError(f'SQL failed: {event}')
        if error is not None and (run.returncode == 0 or error not in run.stderr):
            raise AssertionError(f'expected {error!r}: {event}')
        return event['stdout']

    try:
        if sql('SHOW data_directory') != str(NODE):
            raise AssertionError('connected to unexpected PGDATA')
        for _ in range(100):
            oid = 900000000 + secrets.randbelow(100000000)
            directory = NODE / 'pg_parwal' / str(oid)
            if not directory.exists():
                break
        else:
            raise AssertionError('no unused synthetic partition ID')
        result['partition_id'] = oid
        for plsn in range(1, 4):
            payload = f'old-{plsn}'.encode().hex()
            sql('SELECT partdist.partwal_verify_and_sync_record('
                f"{oid}::oid,{plsn},'0/{plsn:X}000001'::pg_lsn,"
                f"255,9,4,{8600 + plsn},decode('{payload}','hex'))")
        stage = json.loads(sql('SELECT partdist.partwal_stage_conflict_truncate('
                               f'{oid}::oid,902014,3,2,1,2)'))
        if stage['phase'] != 'pending' or stage['checkpoint_plsn'] != 2:
            raise AssertionError('stage did not retain a pending cutoff')
        sql('SELECT partdist.partwal_verify_and_sync_record('
            f"{oid}::oid,3,'0/3000001'::pg_lsn,255,9,4,8603,decode('6e65772d33','hex'))")
        old_mode = directory.stat().st_mode & 0o777
        directory.chmod(0o500)
        sql('SELECT partdist.partwal_resolve_conflict_truncate('
            f"{oid}::oid,902014,3,1,2,'commit_new',3)",
            error='cannot create intent temp')
        status = json.loads(sql(f'SELECT partdist.partwal_conflict_truncate_status({oid}::oid)'))
        if status['phase'] != 'pending':
            raise AssertionError('resolve write denial incorrectly cleared pending intent')
        directory.chmod(old_mode)
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        resolved = json.loads(sql('SELECT partdist.partwal_resolve_conflict_truncate('
                                  f"{oid}::oid,902014,3,1,2,'commit_new',3)"))
        if resolved['phase'] != 'resolved' or resolved['final_plsn'] != 3:
            raise AssertionError('resolve retry did not persist completed intent')
        result['passed'] = True
        return 0
    except Exception as exc:
        result['failure'] = {'message': str(exc), 'traceback': traceback.format_exc()}
        return 1
    finally:
        if directory is not None and old_mode is not None and directory.exists():
            directory.chmod(old_mode)
        EVIDENCE.write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')


if __name__ == '__main__':
    sys.exit(main())
