#!/usr/bin/env python3
"""Fault-test the real staged ParWAL physical path in one marked v8 PGDATA.

Synthetic partition IDs isolate the physical subprotocol. This does not claim
that Raft conflict recovery or business migration has been validated.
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
EVIDENCE = ROOT / 'evidence' / 'partwal-conflict-stage-fault-r1.json'
PG_BIN = Path('/work/pg-install/bin')


def main() -> int:
    if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or
            os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') != socket.gethostname() or
            not Path('/.dockerenv').is_file() or os.geteuid() == 0 or
            ROOT.parent != Path('/work') or EVIDENCE.exists() or
            (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_bytes() !=
            b'SHARDPG DISPOSABLE SCALE TEST ONLY\n'):
        raise RuntimeError('not the selected disposable v8 container')
    for path in (ROOT, NODE, ROOT / 'evidence', PG_BIN):
        if not path.is_dir() or any(p.is_symlink() for p in (path, *path.parents)):
            raise RuntimeError(f'unsafe fixture path: {path}')
    if NODE.stat().st_uid != os.geteuid():
        raise RuntimeError('node47 PGDATA owner mismatch')

    evidence: dict = {'passed': False, 'events': [], 'partition_ids': []}
    events: list[dict] = evidence['events']
    env = dict(os.environ, PGHOST='127.0.0.1', PGPORT='18747',
               PGUSER='postgres', PGDATABASE='postgres',
               PGPASSFILE=str(ROOT / 'node47.pgpass'))

    def sql(statement: str, *, fault: int = 0, error: str | None = None) -> str:
        run_env = dict(env)
        if fault:
            run_env['PGOPTIONS'] = f'-c shardpg.test_partwal_conflict_fault={fault}'
        run = subprocess.run([str(PG_BIN / 'psql'), '-X', '-qAt',
                              '-v', 'ON_ERROR_STOP=1', '-c', statement],
                             env=run_env, capture_output=True, text=True, timeout=90)
        event = {'sql': statement, 'fault': fault, 'exit': run.returncode,
                 'stdout': run.stdout.strip(), 'stderr': run.stderr.strip()}
        events.append(event)
        if error is None and run.returncode:
            raise AssertionError(f'unexpected SQL failure: {event}')
        if error is not None and (run.returncode == 0 or error not in run.stderr):
            raise AssertionError(f'expected {error!r}: {event}')
        return event['stdout']

    def new_oid() -> int:
        for _ in range(100):
            oid = 900000000 + secrets.randbelow(100000000)
            if oid not in evidence['partition_ids'] and not (NODE / 'pg_parwal' / str(oid)).exists():
                evidence['partition_ids'].append(oid)
                return oid
        raise AssertionError('unable to select unused synthetic partition ID')

    def checkpoint(oid: int) -> tuple[int, int]:
        path = NODE / 'pg_parwal' / str(oid) / 'checkpoint'
        if not path.exists():
            return (0, 0)
        raw = path.read_bytes()
        if len(raw) != 24:
            raise AssertionError(f'bad checkpoint length for {oid}: {len(raw)}')
        relfilenode = struct.unpack_from('<I', raw, 4)[0]
        plsn = struct.unpack_from('<Q', raw, 16)[0]
        events.append({'checkpoint_file': str(path), 'relfilenode': relfilenode,
                       'plsn': plsn})
        return relfilenode, plsn

    def physical(oid: int) -> list[int]:
        directory = NODE / 'pg_parwal' / str(oid)
        values: list[int] = []
        for path in sorted(directory.iterdir()):
            if not re.fullmatch(r'[0-9A-F]{24}', path.name):
                continue
            raw = path.read_bytes()
            pos = 0
            while pos < len(raw):
                if len(raw) - pos < 40:
                    raise AssertionError(f'short physical header in {path}')
                magic, part = struct.unpack_from('<II', raw, pos)
                plsn = struct.unpack_from('<Q', raw, pos + 16)[0]
                data_len = struct.unpack_from('<I', raw, pos + 28)[0]
                if magic != 0x50415254 or part != oid or pos + 40 + data_len > len(raw):
                    raise AssertionError(f'corrupt physical record in {path}')
                values.append(plsn)
                pos += 40 + data_len
        events.append({'physical_partition': oid, 'plsn': values})
        return sorted(values)

    def record(oid: int, plsn: int, new: bool = False) -> int:
        payload = (f'new-{plsn}' if new else f'old-{plsn}').encode()
        orig = f'0/{plsn:X}000001'
        value = sql('SELECT partdist.partwal_verify_and_sync_record('
                    f"{oid}::oid,{plsn},'{orig}'::pg_lsn,255,9,4,"
                    f"{8000 + plsn},decode('{payload.hex()}','hex'))")
        return int(value)

    def seed(oid: int) -> None:
        for plsn in range(1, 5):
            if record(oid, plsn) != plsn:
                raise AssertionError('RDL-byte seed append did not return its PLSN')
        if checkpoint(oid)[1] != 4 or physical(oid) != [1, 2, 3, 4]:
            raise AssertionError(f'physical seed is incomplete for {oid}')

    def stage(oid: int, *, fault: int = 0,
              error: str | None = None) -> dict | None:
        raw = sql('SELECT partdist.partwal_stage_conflict_truncate('
                  f'{oid}::oid,902012,3,2,1,2)', fault=fault, error=error)
        return json.loads(raw) if error is None else None

    def status(oid: int) -> dict:
        return json.loads(sql(f'SELECT partdist.partwal_conflict_truncate_status({oid}::oid)'))

    def resolve(oid: int, mode: str, final: int) -> dict:
        return json.loads(sql('SELECT partdist.partwal_resolve_conflict_truncate('
                              f"{oid}::oid,902012,3,1,2,'{mode}',{final})"))

    def restart(tag: str) -> None:
        log = ROOT / 'evidence' / f'partwal-conflict-{tag}-restart.log'
        if log.exists():
            raise AssertionError(f'restart evidence exists: {log}')
        for command in ([str(PG_BIN / 'pg_ctl'), '-D', str(NODE), '-m', 'fast', '-w', 'stop'],
                        [str(PG_BIN / 'pg_ctl'), '-D', str(NODE), '-l', str(log), '-w', 'start']):
            run = subprocess.run(command, capture_output=True, text=True, timeout=90)
            events.append({'command': command, 'exit': run.returncode,
                           'stdout': run.stdout.strip(), 'stderr': run.stderr.strip()})
            if run.returncode:
                raise AssertionError(f'restart failed: {run.stderr or run.stdout}')

    try:
        if sql('SHOW data_directory') != str(NODE):
            raise AssertionError('connected to unexpected PGDATA')
        if sql("SELECT current_setting('shardpg.test_partwal_conflict_fault')") != '0':
            raise AssertionError('fault build is not installed')
        for func in ('partwal_verify_and_sync_record(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea)',
                     'partwal_stage_conflict_truncate(oid,bigint,bigint,bigint,bigint,bigint)',
                     'partwal_resolve_conflict_truncate(oid,bigint,bigint,bigint,bigint,text,bigint)'):
            acl = ("SELECT EXISTS (SELECT 1 FROM pg_proc p, "
                   "aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a "
                   f"WHERE p.oid='partdist.{func}'::regprocedure "
                   "AND a.grantee=0 AND a.privilege_type='EXECUTE')")
            if sql(acl) != 'f':
                raise AssertionError(f'PUBLIC still has EXECUTE on {func}')
        for fault, expected_cp, expected_physical in ((1, 4, [1, 2, 3, 4]),
                                                       (2, 2, [1, 2, 3, 4]),
                                                       (3, 2, [1, 2, 4]),
                                                       (4, 2, [1, 2])):
            oid = new_oid()
            seed(oid)
            if status(oid)['phase'] != 'none':
                raise AssertionError('new partition unexpectedly has conflict intent')
            messages = {1: 'after durable intent', 2: 'after durable cutoff checkpoint',
                        3: 'after first physical suffix mutation',
                        4: 'after durable physical suffix trim'}
            stage(oid, fault=fault, error=messages[fault])
            if status(oid)['phase'] != 'pending' or checkpoint(oid)[1] != expected_cp:
                raise AssertionError(f'fault {fault} did not retain expected pending state')
            if physical(oid) != expected_physical:
                raise AssertionError(f'fault {fault} physical suffix differs')
            sql('SELECT partdist.partwal_follower_append('
                f"{oid}::oid,5,'0/5000001'::pg_lsn,255,9,4,8005,decode('78','hex'))",
                error='pending durable truncation intent')
            restart(f'fault{fault}')
            if status(oid)['phase'] != 'pending':
                raise AssertionError(f'pending intent was lost after restart, fault {fault}')
            if fault == 3:
                if stage(oid)['phase'] != 'pending' or checkpoint(oid)[1] != 2:
                    raise AssertionError('same-tuple stage did not finish partial physical trim')
                if physical(oid) != [1, 2]:
                    raise AssertionError('retry left stale suffix after partial trim')
            for plsn in range(1, 5):
                if record(oid, plsn) != plsn:
                    raise AssertionError(f'old RDL physical repair failed at {plsn}')
            if resolve(oid, 'restore_old', 4)['phase'] != 'resolved':
                raise AssertionError('restore_old did not resolve intent')
            if checkpoint(oid)[1] != 4 or physical(oid) != [1, 2, 3, 4]:
                raise AssertionError('old RDL suffix did not match after recovery')
            # The same conflict can recur after restore_old: it must re-enter
            # pending and trim, rather than treating the old resolution as done.
            if stage(oid)['phase'] != 'pending' or physical(oid) != [1, 2]:
                raise AssertionError('restored old suffix could not be staged again')
            if resolve(oid, 'commit_new', 2)['phase'] != 'resolved':
                raise AssertionError('durable RDL truncate with absent replacement cannot resolve')
            if stage(oid)['phase'] != 'resolved':
                raise AssertionError('same committed conflict was re-executed')

        oid = new_oid()
        seed(oid)
        if stage(oid)['phase'] != 'pending' or checkpoint(oid)[1] != 2:
            raise AssertionError('normal stage did not persist cutoff')
        for plsn in (3, 4):
            if record(oid, plsn, new=True) != plsn:
                raise AssertionError('pending exact RDL replacement append failed')
        if resolve(oid, 'commit_new', 4)['phase'] != 'resolved':
            raise AssertionError('replacement suffix was not resolved')
        if physical(oid) != [1, 2, 3, 4] or checkpoint(oid)[1] != 4:
            raise AssertionError('replacement suffix is not physically complete')
        restart('replacement')
        if status(oid)['phase'] != 'resolved':
            raise AssertionError('resolved replacement marker did not survive restart')
        if resolve(oid, 'commit_new', 4)['phase'] != 'resolved':
            raise AssertionError('repeated same resolution was not idempotent')
        evidence['passed'] = True
        return 0
    except Exception as exc:
        evidence['failure'] = {'message': str(exc), 'traceback': traceback.format_exc()}
        return 1
    finally:
        EVIDENCE.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + '\n')


if __name__ == '__main__':
    sys.exit(main())
