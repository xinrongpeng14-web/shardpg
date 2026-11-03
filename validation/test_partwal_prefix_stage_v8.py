#!/usr/bin/env python3
"""Positive staged truncation with the new strict physical-prefix inventory."""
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
EVIDENCE = ROOT / 'evidence' / 'partwal-prefix-stage-positive-r1.json'
BIN = Path('/work/pg-install/bin')


def main() -> int:
    if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or
            os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') != socket.gethostname() or
            not Path('/.dockerenv').is_file() or os.geteuid() == 0 or
            ROOT.parent != Path('/work') or EVIDENCE.exists() or
            (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_bytes() !=
            b'SHARDPG DISPOSABLE SCALE TEST ONLY\n'):
        raise RuntimeError('not the selected disposable v8 fixture')
    for path in (ROOT, NODE, ROOT / 'evidence', BIN):
        if not path.is_dir() or any(p.is_symlink() for p in (path, *path.parents)):
            raise RuntimeError(f'unsafe fixture path: {path}')
    if NODE.stat().st_uid != os.geteuid():
        raise RuntimeError('PGDATA owner mismatch')
    events: list[dict] = []
    result: dict = {'passed': False, 'events': events}
    env = dict(os.environ, PGHOST='127.0.0.1', PGPORT='18747',
               PGUSER='postgres', PGDATABASE='postgres',
               PGPASSFILE=str(ROOT / 'pgpass'))

    def sql(statement: str) -> str:
        run = subprocess.run([str(BIN / 'psql'), '-X', '-qAt',
                              '-v', 'ON_ERROR_STOP=1', '-c', statement],
                             env=env, capture_output=True, text=True, timeout=90)
        item = {'sql': statement, 'exit': run.returncode,
                'stdout': run.stdout.strip(), 'stderr': run.stderr.strip()}
        events.append(item)
        if run.returncode:
            raise AssertionError(f'SQL failed: {item}')
        return item['stdout']

    try:
        if sql('SHOW data_directory') != str(NODE):
            raise AssertionError('connected to unexpected PGDATA')
        for _ in range(100):
            oid = 900000000 + secrets.randbelow(100000000)
            if not (NODE / 'pg_parwal' / str(oid)).exists():
                break
        else:
            raise AssertionError('no unused synthetic partition ID')
        result['synthetic_partition_id'] = oid
        for plsn in range(1, 5):
            body = f'old-{plsn}'.encode().hex()
            sql('SELECT partdist.partwal_verify_and_sync_record('
                f"{oid}::oid,{plsn},'0/{plsn:X}000001'::pg_lsn,"
                f"255,9,4,{9100 + plsn},decode('{body}','hex'))")
        before = json.loads(sql(
            f'SELECT partdist.partwal_verify_prefix_inventory({oid}::oid,2)'))
        if before['prefix_count'] != 2 or before['physical_max_plsn'] != 4:
            raise AssertionError(f'pre-stage inventory incorrect: {before}')
        staged = json.loads(sql('SELECT partdist.partwal_stage_conflict_truncate('
                               f'{oid}::oid,904002,3,2,1,2)'))
        if staged['phase'] != 'pending' or staged['checkpoint_plsn'] != 2:
            raise AssertionError(f'pending intent missing: {staged}')
        trimmed = json.loads(sql(
            f'SELECT partdist.partwal_verify_prefix_inventory({oid}::oid,2)'))
        if trimmed['prefix_count'] != 2 or trimmed['physical_max_plsn'] != 2:
            raise AssertionError(f'trimmed inventory incorrect: {trimmed}')
        resolved = json.loads(sql('SELECT partdist.partwal_resolve_conflict_truncate('
                                 f"{oid}::oid,904002,3,1,2,'commit_new',2)"))
        if resolved['phase'] != 'resolved' or resolved['resolution'] != 'commit_new':
            raise AssertionError(f'resolution incorrect: {resolved}')
        result['passed'] = True
        return 0
    except Exception as exc:
        result['failure'] = {'message': str(exc), 'traceback': traceback.format_exc()}
        return 1
    finally:
        EVIDENCE.write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')


if __name__ == '__main__':
    sys.exit(main())
