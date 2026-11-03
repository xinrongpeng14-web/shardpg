#!/usr/bin/env python3
"""Exercise a real ParWAL segment switch in the marked disposable v8 fixture."""
from __future__ import annotations

import argparse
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
PG_BIN = Path('/work/pg-install/bin')
MARKER = b'SHARDPG DISPOSABLE SCALE TEST ONLY\n'


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--phase', choices=('fault', 'normal'), required=True)
    args = parser.parse_args()
    evidence_path = ROOT / 'evidence' / f'partwal-segment-switch-{args.phase}-r4.json'
    if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or
            os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') != socket.gethostname() or
            not Path('/.dockerenv').is_file() or os.geteuid() == 0 or
            ROOT.parent != Path('/work') or evidence_path.exists() or
            (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_bytes() != MARKER):
        raise RuntimeError('not the selected marked disposable fixture')
    for path in (ROOT, ROOT / 'node47', ROOT / 'evidence', PG_BIN, ROOT / 'socket'):
        if (not path.is_dir() or any(p.is_symlink() for p in (path, *path.parents))):
            raise RuntimeError(f'unsafe fixture path: {path}')
    if (ROOT / 'node47').stat().st_uid != os.geteuid():
        raise RuntimeError('node47 PGDATA is not owned by the test OS user')

    events: list[dict] = []
    evidence: dict = {'passed': False, 'phase': args.phase, 'events': events}
    env = dict(os.environ, PGHOST='127.0.0.1', PGPORT='18747',
               PGUSER='postgres', PGDATABASE='postgres',
               PGPASSFILE=str(ROOT / 'node47.pgpass'))

    def sql(statement: str, *, fault: bool = False, error: str | None = None) -> str:
        run_env = dict(env)
        if fault:
            run_env['PGOPTIONS'] = '-c shardpg.test_partwal_segment_switch_sync_fail=on'
        run = subprocess.run([str(PG_BIN / 'psql'), '-X', '-qAt',
                              '-v', 'ON_ERROR_STOP=1', '-c', statement],
                             env=run_env, capture_output=True, text=True, timeout=60)
        event = {'sql': statement, 'fault': fault, 'exit': run.returncode,
                 'stdout': run.stdout.strip(), 'stderr': run.stderr.strip()}
        events.append(event)
        if error is None and run.returncode:
            raise AssertionError(f'unexpected SQL error: {event}')
        if error is not None and (run.returncode == 0 or error not in run.stderr):
            raise AssertionError(f'expected {error!r}: {event}')
        return event['stdout']

    def checkpoint(oid: int) -> int:
        path = ROOT / 'node47' / 'pg_parwal' / str(oid) / 'checkpoint'
        if not path.exists():
            return 0
        raw = path.read_bytes()
        if len(raw) != 24:
            raise AssertionError(f'checkpoint has unexpected length {len(raw)}')
        value = struct.unpack_from('<Q', raw, 16)[0]
        events.append({'checkpoint_file': str(path), 'last_part_lsn': value})
        return value

    def verify(oid: int, plsn: int) -> int:
        byte = '61' if plsn == 1 else '62'
        orig_lsn = '0/1000001' if plsn == 1 else '0/2000001'
        value = sql('SELECT partdist.partwal_verify_and_sync_record('
                    f"{oid}::oid,{plsn},'{orig_lsn}'::pg_lsn,255,9,4,"
                    f"{8000 + plsn},decode('{byte}','hex'))")
        return int(value)

    def restart() -> None:
        log_path = ROOT / 'evidence' / f'partwal-segment-switch-{args.phase}-r4-restart.log'
        if log_path.exists():
            raise AssertionError(f'restart log already exists: {log_path}')
        for command in ([str(PG_BIN / 'pg_ctl'), '-D', str(ROOT / 'node47'),
                         '-m', 'fast', '-w', 'stop'],
                        [str(PG_BIN / 'pg_ctl'), '-D', str(ROOT / 'node47'),
                         '-l', str(log_path), '-w', 'start']):
            run = subprocess.run(command, text=True, capture_output=True, timeout=90)
            events.append({'command': command, 'exit': run.returncode,
                           'stdout': run.stdout.strip(), 'stderr': run.stderr.strip()})
            if run.returncode:
                raise AssertionError(f'node47 restart failed: {run.stderr or run.stdout}')

    try:
        if sql('SHOW data_directory') != str(ROOT / 'node47'):
            raise AssertionError('connection reached an unexpected PGDATA')
        segsize = int(sql("SELECT pg_size_bytes(current_setting('wal_segment_size'))"))
        if segsize != 16777216:
            raise AssertionError(f'probe requires the fixture 16 MiB segment size: {segsize}')
        if args.phase == 'fault':
            if sql("SELECT current_setting('shardpg.test_partwal_segment_switch_sync_fail')") != 'off':
                raise AssertionError('fault hook is not registered as off by default')
            sql("CREATE OR REPLACE FUNCTION partdist.test_partwal_segment_switch(oid) RETURNS bigint "
                "LANGUAGE c STRICT VOLATILE AS '$libdir/pg_partdist',"
                "'pg_partdist_test_partwal_segment_switch'")
            ids = []
            for _ in range(2):
                for _try in range(100):
                    oid = 900000000 + secrets.randbelow(100000000)
                    if not (ROOT / 'node47' / 'pg_parwal' / str(oid)).exists() and oid not in ids:
                        break
                else:
                    raise AssertionError('unable to choose an unused partition ID')
                ids.append(oid)
            evidence['partition_ids'] = ids
            fault_oid, normal_oid = ids
            sql(f'SELECT partdist.test_partwal_segment_switch({fault_oid}::oid)',
                fault=True, error='simulated old-segment sync failure')
            if checkpoint(fault_oid) != 0:
                raise AssertionError('failed segment switch advanced the checkpoint')
            if verify(fault_oid, 1) != 1 or verify(fault_oid, 2) != 2:
                raise AssertionError('exact RDL-byte recovery did not restore both records')
            if checkpoint(fault_oid) != 2:
                raise AssertionError('recovered segment switch did not durably checkpoint both records')
            if sql(f'SELECT partdist.test_partwal_segment_switch({normal_oid}::oid)') != '2':
                raise AssertionError('normal same-writer segment switch did not append two records')
            if checkpoint(normal_oid) != 2:
                raise AssertionError('normal same-writer segment switch did not checkpoint')
            for oid in ids:
                if verify(oid, 1) != 1 or verify(oid, 2) != 2:
                    raise AssertionError(f'physical segments failed exact check for {oid}')
            restart()
            for oid in ids:
                if checkpoint(oid) != 2 or verify(oid, 1) != 1 or verify(oid, 2) != 2:
                    raise AssertionError(f'physical segments did not survive restart: {oid}')
            sql('DROP FUNCTION partdist.test_partwal_segment_switch(oid)')
        else:
            previous = json.loads((ROOT / 'evidence' / 'partwal-segment-switch-fault-r4.json').read_text())
            if not previous.get('passed'):
                raise AssertionError('fault build result is not a successful prerequisite')
            ids = previous['partition_ids']
            evidence['partition_ids'] = ids
            if sql("SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace "
                   "WHERE n.nspname='partdist' AND p.proname='test_partwal_segment_switch'") != '0':
                raise AssertionError('fault-only SQL test binding remains after fault test')
            if sql("SELECT current_setting('shardpg.test_partwal_segment_switch_sync_fail', true)") not in ('', None):
                raise AssertionError('normal build still registers the fault GUC')
            restart()
            for oid in ids:
                if checkpoint(oid) != 2 or verify(oid, 1) != 1 or verify(oid, 2) != 2:
                    raise AssertionError(f'normal build could not recover segment pair {oid}')
        evidence['passed'] = True
        return 0
    except Exception as exc:
        evidence['failure'] = {'message': str(exc), 'traceback': traceback.format_exc()}
        return 1
    finally:
        evidence_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + '\n')


if __name__ == '__main__':
    sys.exit(main())
