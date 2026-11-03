#!/usr/bin/env python3
"""Exercise real ParWAL checkpoint and RDL-byte recovery in a marked container.

This uses an isolated synthetic partition ID, not a data-group Raft vote. The
fault build injects checkpoint write/file-sync/directory-sync errors after the
segment append and verifies that the caller receives ERROR before retry.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import traceback


MARKER = b'SHARDPG DISPOSABLE SCALE TEST ONLY\n'


def guarded(args) -> tuple[Path, Path, Path]:
    if os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or not Path('/.dockerenv').is_file():
        raise RuntimeError('requires an explicitly marked disposable Docker fixture')
    if os.geteuid() == 0 or socket.gethostname() != os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME'):
        raise RuntimeError('requires the selected container and non-root PostgreSQL OS user')
    for path in (args.fixture_root, args.pgdata, args.evidence, args.pg_bin, args.socket_dir):
        if not path.is_absolute() or '..' in path.parts or any(p.is_symlink() for p in (path, *path.parents)):
            raise RuntimeError(f'unsafe or symlinked path: {path}')
    root, pgdata, evidence = args.fixture_root, args.pgdata, args.evidence
    if root.parent != Path('/work') or not re.fullmatch(r'scale-e2e-v[0-9]+', root.name):
        raise RuntimeError('fixture must be a direct /work/scale-e2e-vN directory')
    if (root / 'DISPOSABLE-SCALE-FIXTURE').read_bytes() != MARKER:
        raise RuntimeError('disposable fixture marker mismatch')
    if (pgdata.parent != root or not re.fullmatch(r'node[0-9]+', pgdata.name) or
            pgdata.stat().st_uid != os.geteuid() or evidence.parent != root / 'evidence' or
            evidence.exists() or not evidence.parent.is_dir() or args.socket_dir != root / 'socket'):
        raise RuntimeError('PGDATA, socket or evidence is outside the marked fixture')
    if not 1 <= args.port <= 65535:
        raise RuntimeError('invalid port')
    return root, pgdata, evidence


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--fixture-root', type=Path, required=True)
    ap.add_argument('--pgdata', type=Path, required=True)
    ap.add_argument('--socket-dir', type=Path, required=True)
    ap.add_argument('--pg-bin', type=Path, required=True)
    ap.add_argument('--port', type=int, required=True)
    ap.add_argument('--evidence', type=Path, required=True)
    ap.add_argument('--fault-build', action='store_true')
    args = ap.parse_args()
    root, pgdata, evidence_path = guarded(args)
    base_env = dict(os.environ, PGHOST=str(args.socket_dir), PGPORT=str(args.port),
                    PGUSER='postgres', PGDATABASE='postgres')
    psql = str(args.pg_bin / 'psql')
    pgctl = str(args.pg_bin / 'pg_ctl')
    events: list[dict] = []
    evidence = {'fixture': str(root), 'pgdata': str(pgdata), 'port': args.port,
                'fault_build': args.fault_build, 'events': events, 'passed': False}

    def sql(statement: str, *, fault: int = 0, error: str | None = None) -> str:
        env = dict(base_env)
        if fault:
            env['PGOPTIONS'] = f'-c shardpg.test_partwal_checkpoint_fault={fault}'
        run = subprocess.run([psql, '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-c', statement],
                             env=env, text=True, capture_output=True, timeout=60, check=False)
        events.append({'sql': statement, 'fault': fault, 'exit': run.returncode,
                       'stdout': run.stdout.strip()[:1000], 'stderr': run.stderr.strip()[:1000]})
        if error is None and run.returncode:
            raise AssertionError(f'unexpected SQL failure: {run.stderr.strip()}')
        if error is not None and (run.returncode == 0 or error not in run.stderr):
            raise AssertionError(f'expected {error!r}, got exit={run.returncode}: {run.stderr.strip()}')
        return run.stdout.strip()

    def verify(oid: int, plsn: int, gxid: int, payload: bytes, *, fault: int = 0,
               error: str | None = None) -> str:
        return sql(f'SELECT partdist.partwal_verify_and_sync_record('
                   f"{oid}::oid,{plsn},'0/0'::pg_lsn,255,9,4,{gxid},"
                   f"decode('{payload.hex()}','hex'))", fault=fault, error=error)

    def append(oid: int, plsn: int, gxid: int, payload: bytes) -> str:
        return (f'SELECT partdist.partwal_follower_append('
                f"{oid}::oid,{plsn},'0/0'::pg_lsn,255,9,4,{gxid},"
                f"decode('{payload.hex()}','hex'))")

    def checkpoint(oid: int) -> int:
        return int(sql(f'SELECT partdist.get_partition_flush_lsn({oid}::oid)'))

    try:
        if Path(sql('SHOW data_directory')) != pgdata:
            raise AssertionError('connected server is not the marked PGDATA')
        if args.fault_build and sql("SELECT current_setting('shardpg.test_partwal_checkpoint_fault')") != '0':
            raise AssertionError('fault hook is not registered by the disposable fault build')
        for _ in range(100):
            oid = 900000000 + secrets.randbelow(100000000)
            if not (pgdata / 'pg_parwal' / str(oid)).exists():
                break
        else:
            raise AssertionError('unable to choose an unused synthetic partition ID')
        evidence['partition_id'] = oid
        records = {n: (7000 + n, f'rdl-proof-{n}'.encode()) for n in range(1, 7)}

        gxid, payload = records[1]
        if verify(oid, 1, gxid, payload) != '1' or checkpoint(oid) != 1:
            raise AssertionError('missing initial physical tail was not durably appended')
        sql(append(oid, 1, gxid, payload))
        if verify(oid, 1, gxid, payload) != '1':
            raise AssertionError('exact duplicate was not synced')
        verify(oid, 1, gxid + 1, payload, error='conflicts with RDL record')
        if checkpoint(oid) != 1:
            raise AssertionError('mismatched gxid advanced the checkpoint')

        gxid, payload = records[2]
        if verify(oid, 2, gxid, payload) != '2' or checkpoint(oid) != 2:
            raise AssertionError('second tail repair failed')
        segs = sorted((pgdata / 'pg_parwal' / str(oid)).glob('00000001[0-9A-F]*'))
        if len(segs) != 1:
            raise AssertionError(f'expected one synthetic segment, found {segs}')
        with segs[0].open('ab') as stream:
            stream.write(b'\x12\x34\x56')
            stream.flush()
            os.fsync(stream.fileno())
        gxid, payload = records[3]
        if verify(oid, 3, gxid, payload) != '3' or checkpoint(oid) != 3:
            raise AssertionError('partial physical tail could not be trimmed and repaired')

        if args.fault_build:
            for stage, plsn, failure in ((1, 4, 'simulated checkpoint write failure'),
                                         (2, 5, 'simulated checkpoint file sync failure'),
                                         (3, 6, 'simulated checkpoint directory sync failure')):
                gxid, payload = records[plsn]
                sql('SELECT partdist.partwal_defer_sync_begin(); '
                    + append(oid, plsn, gxid, payload) + '; '
                    + 'SELECT partdist.partwal_defer_sync_end()', fault=stage, error=failure)
                if verify(oid, plsn, gxid, payload) != str(plsn) or checkpoint(oid) != plsn:
                    raise AssertionError(f'RDL retry did not repair checkpoint after fault stage {stage}')
        else:
            for plsn in (4, 5, 6):
                gxid, payload = records[plsn]
                if verify(oid, plsn, gxid, payload) != str(plsn):
                    raise AssertionError(f'normal ParWAL tail append {plsn} failed')

        if checkpoint(oid) != 6:
            raise AssertionError('final ParWAL checkpoint does not cover every verified record')
        restart_log = evidence_path.with_suffix('.restart.log')
        if restart_log.exists():
            raise AssertionError('restart log already exists; preserve previous evidence')
        for command in ([pgctl, '-D', str(pgdata), '-m', 'fast', '-w', 'stop'],
                        [pgctl, '-D', str(pgdata), '-l', str(restart_log), '-w', 'start']):
            run = subprocess.run(command, text=True, capture_output=True, timeout=90, check=False)
            events.append({'command': command, 'exit': run.returncode,
                           'stdout': run.stdout.strip(), 'stderr': run.stderr.strip()})
            if run.returncode:
                raise AssertionError(f'restart command failed: {run.stderr or run.stdout}')
        if checkpoint(oid) != 6:
            raise AssertionError('checkpoint was not recovered after normal restart')
        for plsn, (gxid, payload) in records.items():
            if verify(oid, plsn, gxid, payload) != str(plsn):
                raise AssertionError(f'record {plsn} was not verified after restart')
        evidence['passed'] = True
        return 0
    except Exception as exc:
        evidence['failure'] = {'message': str(exc), 'traceback': traceback.format_exc()}
        return 1
    finally:
        evidence_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + '\n')


if __name__ == '__main__':
    raise SystemExit(main())
