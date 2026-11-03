#!/usr/bin/env python3
"""Construct a synthetic prior-primary checkpoint and verify stage preserves it.

The four-byte relfilenode change is an isolated fixture injection while node47
is stopped. It is not a repair procedure or product migration acceptance.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import secrets
import socket
import struct
import subprocess
import sys
import traceback


ROOT = Path('/work/scale-e2e-v8')
NODE = ROOT / 'node47'
EVIDENCE = ROOT / 'evidence' / 'partwal-conflict-checkpoint-identity-r1.json'
BIN = Path('/work/pg-install/bin')


def main() -> int:
    if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or
            os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') != socket.gethostname() or
            not Path('/.dockerenv').is_file() or os.geteuid() == 0 or
            ROOT.parent != Path('/work') or EVIDENCE.exists() or
            (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_bytes() !=
            b'SHARDPG DISPOSABLE SCALE TEST ONLY\n'):
        raise RuntimeError('not the selected marked disposable fixture')
    for path in (ROOT, NODE, ROOT / 'evidence', BIN):
        if not path.is_dir() or any(p.is_symlink() for p in (path, *path.parents)):
            raise RuntimeError(f'unsafe fixture path: {path}')
    if NODE.stat().st_uid != os.geteuid():
        raise RuntimeError('node47 ownership mismatch')
    events: list[dict] = []
    result: dict = {'passed': False, 'events': events,
                    'injection': 'synthetic relfilenode field written only while node47 stopped'}
    env = dict(os.environ, PGHOST='127.0.0.1', PGPORT='18747',
               PGUSER='postgres', PGDATABASE='postgres',
               PGPASSFILE=str(ROOT / 'node47.pgpass'))

    def sql(statement: str) -> str:
        run = subprocess.run([str(BIN / 'psql'), '-X', '-qAt',
                              '-v', 'ON_ERROR_STOP=1', '-c', statement],
                             env=env, text=True, capture_output=True, timeout=60)
        events.append({'sql': statement, 'exit': run.returncode,
                       'stdout': run.stdout.strip(), 'stderr': run.stderr.strip()})
        if run.returncode:
            raise AssertionError(f'SQL failed: {run.stderr.strip()}')
        return run.stdout.strip()

    def pgctl(*args: str) -> None:
        run = subprocess.run([str(BIN / 'pg_ctl'), '-D', str(NODE), *args],
                             text=True, capture_output=True, timeout=90)
        events.append({'command': list(args), 'exit': run.returncode,
                       'stdout': run.stdout.strip(), 'stderr': run.stderr.strip()})
        if run.returncode:
            raise AssertionError(f'node47 pg_ctl failed: {run.stderr or run.stdout}')

    def checkpoint(path: Path) -> tuple[int, int]:
        raw = path.read_bytes()
        if len(raw) != 24:
            raise AssertionError(f'bad checkpoint length {len(raw)}')
        return struct.unpack_from('<I', raw, 4)[0], struct.unpack_from('<Q', raw, 16)[0]

    try:
        if sql('SHOW data_directory') != str(NODE):
            raise AssertionError('connection reached unexpected PGDATA')
        for _ in range(100):
            oid = 900000000 + secrets.randbelow(100000000)
            if not (NODE / 'pg_parwal' / str(oid)).exists():
                break
        else:
            raise AssertionError('no unused synthetic partition ID')
        result['partition_id'] = oid
        path = NODE / 'pg_parwal' / str(oid) / 'checkpoint'
        for plsn in range(1, 4):
            payload = f'identity-{plsn}'.encode().hex()
            value = sql('SELECT partdist.partwal_verify_and_sync_record('
                        f"{oid}::oid,{plsn},'0/{plsn:X}000001'::pg_lsn,"
                        f"255,9,4,{8500 + plsn},decode('{payload}','hex'))")
            if value != str(plsn):
                raise AssertionError('seed append returned wrong position')
        if checkpoint(path) != (oid, 3):
            raise AssertionError('seed checkpoint does not carry synthetic OID')
        pgctl('-m', 'fast', '-w', 'stop')
        alternate = oid - 1000000
        with path.open('r+b') as stream:
            stream.seek(4)
            stream.write(struct.pack('<I', alternate))
            stream.flush()
            os.fsync(stream.fileno())
        dir_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
        events.append({'fixture_checkpoint_relnode': alternate,
                       'checkpoint_after_injection': checkpoint(path)})
        pgctl('-l', str(ROOT / 'evidence' / 'partwal-conflict-checkpoint-identity-node47.log'),
              '-w', 'start')
        stage = json.loads(sql('SELECT partdist.partwal_stage_conflict_truncate('
                               f'{oid}::oid,902013,3,2,1,2)'))
        if stage['phase'] != 'pending' or checkpoint(path) != (alternate, 2):
            raise AssertionError('stage changed the prior-primary relfilenode')
        resolved = json.loads(sql('SELECT partdist.partwal_resolve_conflict_truncate('
                                  f"{oid}::oid,902013,3,1,2,'commit_new',2)"))
        if resolved['phase'] != 'resolved':
            raise AssertionError('abandoned replacement could not resolve')
        pgctl('-m', 'fast', '-w', 'stop')
        pgctl('-l', str(ROOT / 'evidence' / 'partwal-conflict-checkpoint-identity-final-node47.log'),
              '-w', 'start')
        if checkpoint(path) != (alternate, 2):
            raise AssertionError('checkpoint relfilenode changed after restart')
        result['preserved_relfilenode'] = alternate
        result['passed'] = True
        return 0
    except Exception as exc:
        result['failure'] = {'message': str(exc), 'traceback': traceback.format_exc()}
        return 1
    finally:
        EVIDENCE.write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')


if __name__ == '__main__':
    sys.exit(main())
