#!/usr/bin/env python3
"""Check staged ParWAL evidence after switching back to the normal binary."""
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
EVIDENCE = ROOT / 'evidence' / 'partwal-conflict-stage-normal-r1.json'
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
    fault = json.loads((ROOT / 'evidence' / 'partwal-conflict-stage-fault-r1.json').read_text())
    identity = json.loads((ROOT / 'evidence' / 'partwal-conflict-checkpoint-identity-r1.json').read_text())
    if not fault.get('passed') or not identity.get('passed'):
        raise RuntimeError('prior fault-build evidence is not passing')
    events: list[dict] = []
    result: dict = {'passed': False, 'events': events,
                    'partition_ids': fault['partition_ids']}
    env = dict(os.environ, PGHOST='127.0.0.1', PGPORT='18747',
               PGUSER='postgres', PGDATABASE='postgres',
               PGPASSFILE=str(ROOT / 'node47.pgpass'))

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

    def checkpoint(oid: int) -> tuple[int, int]:
        raw = (NODE / 'pg_parwal' / str(oid) / 'checkpoint').read_bytes()
        if len(raw) != 24:
            raise AssertionError(f'bad checkpoint length for {oid}')
        return struct.unpack_from('<I', raw, 4)[0], struct.unpack_from('<Q', raw, 16)[0]

    def restart() -> None:
        log = ROOT / 'evidence' / 'partwal-conflict-normal-restart-node47.log'
        if log.exists():
            raise AssertionError('normal restart log already exists')
        for command in ([str(BIN / 'pg_ctl'), '-D', str(NODE), '-m', 'fast', '-w', 'stop'],
                        [str(BIN / 'pg_ctl'), '-D', str(NODE), '-l', str(log), '-w', 'start']):
            run = subprocess.run(command, capture_output=True, text=True, timeout=90)
            events.append({'command': command, 'exit': run.returncode,
                           'stdout': run.stdout.strip(), 'stderr': run.stderr.strip()})
            if run.returncode:
                raise AssertionError(f'restart failed: {run.stderr or run.stdout}')

    try:
        if sql('SHOW data_directory') != str(NODE):
            raise AssertionError('connected to unexpected PGDATA')
        if sql("SELECT current_setting('shardpg.test_partwal_conflict_fault',true)"):
            raise AssertionError('normal binary still exposes conflict fault GUC')
        for oid in fault['partition_ids'][:4]:
            status = json.loads(sql(f'SELECT partdist.partwal_conflict_truncate_status({oid}::oid)'))
            if status['phase'] != 'resolved' or status['resolution'] != 'commit_new' or checkpoint(oid)[1] != 2:
                raise AssertionError(f'fault recovery status changed for partition {oid}')
            for plsn in (1, 2):
                payload = f'old-{plsn}'.encode().hex()
                value = sql('SELECT partdist.partwal_verify_and_sync_record('
                            f"{oid}::oid,{plsn},'0/{plsn:X}000001'::pg_lsn,"
                            f"255,9,4,{8000 + plsn},decode('{payload}','hex'))")
                if value != str(plsn):
                    raise AssertionError('retained prefix did not verify')
        oid = fault['partition_ids'][4]
        status = json.loads(sql(f'SELECT partdist.partwal_conflict_truncate_status({oid}::oid)'))
        if status['phase'] != 'resolved' or status['resolution'] != 'commit_new' or checkpoint(oid)[1] != 4:
            raise AssertionError('replacement status changed under normal binary')
        for plsn in (3, 4):
            payload = f'new-{plsn}'.encode().hex()
            value = sql('SELECT partdist.partwal_verify_and_sync_record('
                        f"{oid}::oid,{plsn},'0/{plsn:X}000001'::pg_lsn,"
                        f"255,9,4,{8000 + plsn},decode('{payload}','hex'))")
            if value != str(plsn):
                raise AssertionError('replacement bytes did not verify')
        identity_oid = identity['partition_id']
        if checkpoint(identity_oid) != (identity['preserved_relfilenode'], 2):
            raise AssertionError('prior-primary relfilenode changed under normal binary')
        sql(f'SELECT partdist.partwal_truncate_to({oid}::oid,2)',
            error='requires a durable Raft conflict intent')
        for _ in range(100):
            fresh = 900000000 + secrets.randbelow(100000000)
            if not (NODE / 'pg_parwal' / str(fresh)).exists():
                break
        else:
            raise AssertionError('no unused synthetic partition ID')
        result['new_partition_id'] = fresh
        if sql('SELECT partdist.partwal_verify_and_sync_record('
               f"{fresh}::oid,1,'0/1000001'::pg_lsn,255,9,4,8991,decode('61','hex'))") != '1':
            raise AssertionError('RDL-first empty-tail append failed under normal binary')
        restart()
        if checkpoint(fresh)[1] != 1 or sql('SELECT partdist.partwal_verify_and_sync_record('
            f"{fresh}::oid,1,'0/1000001'::pg_lsn,255,9,4,8991,decode('61','hex'))") != '1':
            raise AssertionError('new exact ParWAL record did not survive restart')
        result['passed'] = True
        return 0
    except Exception as exc:
        result['failure'] = {'message': str(exc), 'traceback': traceback.format_exc()}
        return 1
    finally:
        EVIDENCE.write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')


if __name__ == '__main__':
    sys.exit(main())
