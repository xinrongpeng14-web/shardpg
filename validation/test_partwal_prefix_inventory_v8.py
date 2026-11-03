#!/usr/bin/env python3
"""Exercise the physical-prefix proof and its fail-closed corrupt-tail cases.

Only fresh synthetic ParWAL partition IDs in the marked disposable v8 node47
are touched. This verifies a physical subprotocol, not a Raft data group.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import secrets
import socket
import struct
import subprocess
import sys
import traceback


ROOT = Path('/work/scale-e2e-v8')
NODE = ROOT / 'node47'
EVIDENCE = ROOT / 'evidence' / 'partwal-prefix-inventory-r1.json'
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
    result: dict = {'passed': False, 'events': events, 'synthetic_partition_ids': {}}
    env = dict(os.environ, PGHOST='127.0.0.1', PGPORT='18747',
               PGUSER='postgres', PGDATABASE='postgres',
               PGPASSFILE=str(ROOT / 'pgpass'))

    def sql(statement: str, error: str | None = None) -> str:
        run = subprocess.run([str(BIN / 'psql'), '-X', '-qAt',
                              '-v', 'ON_ERROR_STOP=1', '-c', statement],
                             env=env, capture_output=True, text=True, timeout=90)
        item = {'sql': statement, 'exit': run.returncode,
                'stdout': run.stdout.strip(), 'stderr': run.stderr.strip()}
        events.append(item)
        if error is None and run.returncode:
            raise AssertionError(f'unexpected SQL failure: {item}')
        if error is not None and (run.returncode == 0 or error not in run.stderr):
            raise AssertionError(f'expected {error!r}: {item}')
        return item['stdout']

    def new_oid(label: str) -> int:
        for _ in range(100):
            oid = 900000000 + secrets.randbelow(100000000)
            if not (NODE / 'pg_parwal' / str(oid)).exists():
                result['synthetic_partition_ids'][label] = oid
                return oid
        raise AssertionError('no unused synthetic partition ID')

    def seed(oid: int) -> None:
        for plsn in (1, 2, 3):
            data = f'prefix-{plsn}'.encode().hex()
            sql('SELECT partdist.partwal_verify_and_sync_record('
                f"{oid}::oid,{plsn},'0/{plsn:X}000001'::pg_lsn,"
                f"255,9,4,{8800 + plsn},decode('{data}','hex'))")

    def restart(command: str) -> None:
        path = ROOT / 'evidence' / f'partwal-prefix-node47-{command}-r1.log'
        if path.exists():
            raise AssertionError(f'restart log already exists: {path}')
        argv = [str(BIN / 'pg_ctl'), '-D', str(NODE)]
        argv += (['-m', 'fast', '-w', 'stop'] if command == 'stop'
                 else ['-l', str(path), '-w', 'start'])
        run = subprocess.run(argv, capture_output=True, text=True, timeout=90)
        events.append({'command': argv, 'exit': run.returncode,
                       'stdout': run.stdout.strip(), 'stderr': run.stderr.strip()})
        if run.returncode:
            raise AssertionError(f'node47 {command} failed: {run.stderr or run.stdout}')

    def records(raw: bytes) -> list[bytes]:
        parts: list[bytes] = []
        pos = 0
        while pos < len(raw):
            if len(raw) - pos < 40:
                raise AssertionError('short synthetic ParWAL header')
            data_len = struct.unpack_from('<I', raw, pos + 28)[0]
            end = pos + 40 + data_len
            if end > len(raw):
                raise AssertionError('short synthetic ParWAL body')
            parts.append(raw[pos:end])
            pos = end
        return parts

    def corrupt(oid: int, kind: str) -> None:
        directory = NODE / 'pg_parwal' / str(oid)
        paths = [p for p in directory.iterdir()
                 if re.fullmatch(r'[0-9A-F]{24}', p.name)]
        if len(paths) != 1 or paths[0].is_symlink():
            raise AssertionError(f'expected one regular synthetic segment: {paths}')
        path = paths[0]
        chunks = records(path.read_bytes())
        if len(chunks) != 3:
            raise AssertionError('synthetic stream did not contain three records')
        new = (b''.join(chunks + [chunks[0]]) if kind == 'duplicate'
               else chunks[0] + chunks[2])
        with path.open('wb') as out:
            out.write(new)
            out.flush()
            os.fsync(out.fileno())
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        events.append({'injected_physical_fault': kind, 'partition_id': oid,
                       'segment': str(path), 'record_plsn':
                       [struct.unpack_from('<Q', chunk, 16)[0] for chunk in records(new)]})

    try:
        if sql('SHOW data_directory') != str(NODE):
            raise AssertionError('connected to unexpected PGDATA')
        dense = new_oid('dense')
        duplicate = new_oid('duplicate')
        hole = new_oid('hole')
        for oid in (dense, duplicate, hole):
            seed(oid)
        for keep, count, max_any in ((3, 3, 3), (2, 2, 3)):
            status = json.loads(sql(
                f'SELECT partdist.partwal_verify_prefix_inventory({dense}::oid,{keep})'))
            if (status['verified_through_plsn'] != keep or
                    status['prefix_count'] != count or
                    status['physical_max_plsn'] != max_any):
                raise AssertionError(f'incorrect dense inventory: {status}')
        sql(f'SELECT partdist.partwal_verify_prefix_inventory({dense}::oid,4)',
            error='physical prefix contains 3 records, expected 4')
        restart('stop')
        corrupt(duplicate, 'duplicate')
        corrupt(hole, 'hole')
        restart('start')
        for label, oid, message in (('duplicate', duplicate, 'physical prefix expected PLSN'),
                                    ('hole', hole, 'physical prefix expected PLSN')):
            sql(f'SELECT partdist.partwal_verify_prefix_inventory({oid}::oid,3)',
                error=message)
            sql('SELECT partdist.partwal_stage_conflict_truncate('
                f'{oid}::oid,904001,3,2,1,2)', error=message)
            status = json.loads(sql(
                f'SELECT partdist.partwal_conflict_truncate_status({oid}::oid)'))
            if status['phase'] != 'none':
                raise AssertionError(f'{label} fault wrote a conflict intent: {status}')
        result['passed'] = True
        return 0
    except Exception as exc:
        result['failure'] = {'message': str(exc), 'traceback': traceback.format_exc()}
        return 1
    finally:
        EVIDENCE.write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')


if __name__ == '__main__':
    sys.exit(main())
