#!/usr/bin/env python3
"""Exercise the live baseline-marker reader across a normal target restart.

This injects local marker files on a disposable fixture node.  It checks the
reader's fail-closed behavior; it does not stand in for a real FULL/END replay,
ParWAL durability, Raft membership, or a power-loss test.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import socket
import struct
import subprocess
import uuid


MAGIC = 0x424C5052
VERSION = 1
LAYOUT = struct.Struct('<IIIIQQQII')


def crc32c(data: bytes) -> int:
    value = 0xFFFFFFFF
    for byte in data:
        value ^= byte
        for _ in range(8):
            value = (value >> 1) ^ (0x82F63B78 if value & 1 else 0)
    return value ^ 0xFFFFFFFF


def marker(shard_oid: int, state: int, base: int, end: int, durable: int) -> bytes:
    empty = LAYOUT.pack(MAGIC, VERSION, shard_oid, state, base, end, durable, 0, 0)
    return LAYOUT.pack(MAGIC, VERSION, shard_oid, state, base, end, durable,
                       crc32c(empty), 0)


def run(command: list[str], *, env: dict | None = None) -> str:
    result = subprocess.run(command, text=True, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, env=env, check=False)
    if result.returncode:
        raise RuntimeError(f'{command[0]} failed: {result.stderr.strip()}')
    return result.stdout.strip()


def durable_write(path: Path, data: bytes) -> None:
    temp = path.with_name(path.name + '.test-tmp')
    with temp.open('xb') as output:
        output.write(data)
        output.flush()
        os.fsync(output.fileno())
    os.replace(temp, path)
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--fixture-root', type=Path, required=True)
    parser.add_argument('--pgdata', type=Path, required=True)
    parser.add_argument('--pg-bin', type=Path, required=True)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, required=True)
    parser.add_argument('--evidence', type=Path, required=True)
    args = parser.parse_args()

    if os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or not Path('/.dockerenv').is_file():
        raise RuntimeError('requires the explicitly marked disposable Docker test environment')
    expected_host = os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME')
    if not expected_host or socket.gethostname() != expected_host:
        raise RuntimeError('the running container hostname does not match the explicit test target')

    for candidate in (args.fixture_root, args.pgdata, args.evidence):
        if not candidate.is_absolute() or '..' in candidate.parts:
            raise RuntimeError('fixture paths must be absolute and may not contain parent traversal')
        for component in (candidate, *candidate.parents):
            if component.is_symlink():
                raise RuntimeError(f'fixture path contains a symlink: {component}')
    root = args.fixture_root.absolute()
    pgdata = args.pgdata.absolute()
    evidence_path = args.evidence.absolute()
    if root.parent != Path('/work') or not re.fullmatch(r'scale-e2e-v[0-9]+', root.name):
        raise RuntimeError('fixture root must be one direct /work/scale-e2e-vN directory')
    marker_path = root / 'DISPOSABLE-SCALE-FIXTURE'
    if marker_path.is_symlink() or marker_path.read_bytes() != b'SHARDPG DISPOSABLE SCALE TEST ONLY\n':
        raise RuntimeError('disposable fixture marker is missing or has unexpected content')
    if not pgdata.is_dir() or pgdata.parent != root or pgdata.is_symlink():
        raise RuntimeError('PGDATA must be one direct node directory under the marked fixture root')
    if evidence_path.parent != root / 'evidence' or not evidence_path.parent.is_dir():
        raise RuntimeError('evidence file must be inside the existing fixture evidence directory')
    if evidence_path.exists() or Path(str(evidence_path) + '.server.log').exists():
        raise RuntimeError('evidence path already exists; keep the first run and choose a new filename')
    env = dict(os.environ, PGHOST=args.host, PGPORT=str(args.port),
               PGUSER='postgres', PGDATABASE='postgres')
    psql = str(args.pg_bin / 'psql')
    pgctl = str(args.pg_bin / 'pg_ctl')

    def sql(query: str) -> str:
        return run([psql, '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-c', query], env=env)

    reported = Path(sql('SHOW data_directory')).absolute()
    if reported != pgdata:
        raise RuntimeError(f'connected node PGDATA {reported} differs from {pgdata}')
    table = '__baseline_proof_fault_' + uuid.uuid4().hex[:12]
    evidence: dict[str, object] = {'pgdata': str(pgdata), 'port': args.port,
                                   'table': table, 'checks': []}
    oid = None
    path = None
    passed = False
    try:
        sql(f'SET citus.enable_ddl_propagation=off; CREATE TABLE public.{table}(id bigint PRIMARY KEY)')
        oid = int(sql(f"SELECT 'public.{table}'::regclass::oid"))
        path = pgdata / 'pg_parwal' / str(oid) / 'baseline_proof'
        path.parent.mkdir(parents=True, exist_ok=False)

        def check(label: str, expected_state: str, expected_pending: str) -> None:
            raw = sql(f"SELECT partdist.shard_baseline_status({oid}::oid)::text")
            status = json.loads(raw)
            pending = sql(f"SELECT partdist.shard_baseline_pending({oid}::oid)")
            evidence['checks'].append({'step': label, 'status': status, 'pending': pending})
            if status.get('state') != expected_state or pending != expected_pending:
                raise AssertionError(f'{label}: state={status.get("state")}, pending={pending}')

        durable_write(path, marker(oid, 1, 11, 0, 0))
        check('open_before_restart', 'open', 't')
        durable_write(path, marker(oid, 2, 11, 20, 0))
        check('end_seen_before_restart', 'end_seen', 't')
        durable_write(path, marker(oid, 3, 11, 20, 20))
        check('complete_without_checkpoint', 'complete', 't')

        run([pgctl, '-D', str(pgdata), '-m', 'fast', '-w', 'stop'])
        run([pgctl, '-D', str(pgdata), '-l', str(evidence_path) + '.server.log', '-w', 'start'])
        check('complete_without_checkpoint_after_restart', 'complete', 't')
        durable_write(path, b'corrupt-baseline-marker')
        check('corrupt_after_restart', 'corrupt', 't')
        passed = True
    finally:
        evidence['passed'] = passed
        evidence_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + '\n')
        # Leave the failed marker/table for inspection.  Only our own probe
        # state is removed after all checks passed.
        if passed and path is not None:
            path.unlink()
            path.parent.rmdir()
            sql(f'DROP TABLE public.{table}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
