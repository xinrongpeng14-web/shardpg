#!/usr/bin/env python3
"""Verify the already injected v8 duplicate/hole faults after r2 assertion fix."""
from __future__ import annotations

import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import traceback


ROOT = Path('/work/scale-e2e-v8')
NODE = ROOT / 'node47'
PRIOR = ROOT / 'evidence' / 'partwal-prefix-inventory-r2.json'
EVIDENCE = ROOT / 'evidence' / 'partwal-prefix-inventory-r3.json'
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
    if previous.get('passed') or "expected 'physical prefix expected PLSN'" not in previous['failure']['message']:
        raise RuntimeError('r2 is not the expected fixture assertion failure')
    ids = previous['synthetic_partition_ids']
    events: list[dict] = []
    result: dict = {'passed': False, 'events': events, 'synthetic_partition_ids': ids,
                    'prior_fixture_failures': [str(PRIOR),
                                               str(ROOT / 'evidence' / 'partwal-prefix-inventory-r1.json')]}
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

    try:
        if sql('SHOW data_directory') != str(NODE):
            raise AssertionError('connected to unexpected PGDATA')
        dense = ids['dense']
        status = json.loads(sql(
            f'SELECT partdist.partwal_verify_prefix_inventory({dense}::oid,3)'))
        if status['prefix_count'] != 3 or status['physical_max_plsn'] != 3:
            raise AssertionError(f'healthy inventory changed: {status}')
        for label, oid, stage_error in (
                ('duplicate', ids['duplicate'], 'physical prefix expected PLSN'),
                ('hole', ids['hole'], 'physical prefix contains 1 records, expected 2')):
            sql(f'SELECT partdist.partwal_verify_prefix_inventory({oid}::oid,3)',
                error='physical prefix expected PLSN')
            sql('SELECT partdist.partwal_stage_conflict_truncate('
                f'{oid}::oid,904001,3,2,1,2)', error=stage_error)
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
