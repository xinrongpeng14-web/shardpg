#!/usr/bin/env python3
"""Resume the v8 physical-prefix fault after r1's multi-segment fixture error."""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import socket
import struct
import subprocess
import sys
import traceback


ROOT = Path('/work/scale-e2e-v8')
NODE = ROOT / 'node47'
PRIOR = ROOT / 'evidence' / 'partwal-prefix-inventory-r1.json'
EVIDENCE = ROOT / 'evidence' / 'partwal-prefix-inventory-r2.json'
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
    previous = json.loads(PRIOR.read_text())
    if previous.get('passed') or 'expected one regular synthetic segment' not in previous['failure']['message']:
        raise RuntimeError('r1 is not the expected multi-segment fixture failure')
    ids = previous['synthetic_partition_ids']
    events: list[dict] = []
    result: dict = {'passed': False, 'events': events, 'synthetic_partition_ids': ids,
                    'prior_fixture_failure': str(PRIOR)}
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

    def segment_records(oid: int) -> dict[int, tuple[Path, bytes]]:
        directory = NODE / 'pg_parwal' / str(oid)
        found: dict[int, tuple[Path, bytes]] = {}
        for path in directory.iterdir():
            if not re.fullmatch(r'[0-9A-F]{24}', path.name):
                continue
            if path.is_symlink() or not path.is_file():
                raise AssertionError(f'unsafe synthetic segment: {path}')
            raw = path.read_bytes()
            pos = 0
            while pos < len(raw):
                if len(raw) - pos < 40:
                    raise AssertionError(f'short synthetic segment header: {path}')
                plsn = struct.unpack_from('<Q', raw, pos + 16)[0]
                length = struct.unpack_from('<I', raw, pos + 28)[0]
                end = pos + 40 + length
                if end > len(raw) or plsn in found:
                    raise AssertionError(f'invalid source segment: {path}')
                found[plsn] = (path, raw[pos:end])
                pos = end
        if sorted(found) != [1, 2, 3]:
            raise AssertionError(f'seed records are incomplete: {sorted(found)}')
        return found

    def fsync_dir(path: Path) -> None:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    try:
        status = subprocess.run([str(BIN / 'pg_ctl'), '-D', str(NODE), 'status'],
                                capture_output=True, text=True)
        if status.returncode == 0:
            raise AssertionError('node47 must still be stopped after r1 fixture failure')
        duplicate = ids['duplicate']
        dup_records = segment_records(duplicate)
        dup_path, first_record = dup_records[1]
        with dup_path.open('ab') as out:
            out.write(first_record)
            out.flush()
            os.fsync(out.fileno())
        fsync_dir(dup_path.parent)
        events.append({'injected': 'duplicate PLSN1', 'partition_id': duplicate,
                       'path': str(dup_path)})

        hole = ids['hole']
        hole_records = segment_records(hole)
        hole_path, second_record = hole_records[2]
        if hole_path.read_bytes() != second_record:
            raise AssertionError('PLSN2 does not occupy an isolated synthetic segment')
        hole_path.unlink()
        fsync_dir(hole_path.parent)
        events.append({'injected': 'missing PLSN2', 'partition_id': hole,
                       'path': str(hole_path)})

        log = ROOT / 'evidence' / 'partwal-prefix-node47-start-r2.log'
        if log.exists():
            raise AssertionError('restart evidence already exists')
        run = subprocess.run([str(BIN / 'pg_ctl'), '-D', str(NODE),
                              '-l', str(log), '-w', 'start'],
                             capture_output=True, text=True, timeout=90)
        events.append({'command': 'start node47', 'exit': run.returncode,
                       'stdout': run.stdout.strip(), 'stderr': run.stderr.strip()})
        if run.returncode:
            raise AssertionError('node47 restart failed')
        if sql('SHOW data_directory') != str(NODE):
            raise AssertionError('connected to unexpected PGDATA')
        dense = ids['dense']
        inventory = json.loads(sql(
            f'SELECT partdist.partwal_verify_prefix_inventory({dense}::oid,3)'))
        if inventory['prefix_count'] != 3 or inventory['physical_max_plsn'] != 3:
            raise AssertionError(f'healthy prefix changed: {inventory}')
        for label, oid in (('duplicate', duplicate), ('hole', hole)):
            sql(f'SELECT partdist.partwal_verify_prefix_inventory({oid}::oid,3)',
                error='physical prefix expected PLSN')
            sql('SELECT partdist.partwal_stage_conflict_truncate('
                f'{oid}::oid,904001,3,2,1,2)',
                error='physical prefix expected PLSN')
            intent = json.loads(sql(
                f'SELECT partdist.partwal_conflict_truncate_status({oid}::oid)'))
            if intent['phase'] != 'none':
                raise AssertionError(f'{label} fault wrote an intent: {intent}')
        result['passed'] = True
        return 0
    except Exception as exc:
        result['failure'] = {'message': str(exc), 'traceback': traceback.format_exc()}
        return 1
    finally:
        EVIDENCE.write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')


if __name__ == '__main__':
    sys.exit(main())
