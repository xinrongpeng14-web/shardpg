#!/usr/bin/env python3
"""TEST FIXTURE ONLY: seed an empty v3 hardstate for a provably fresh test group.

This is an external workaround for fault_cluster.sh; it is not a production
bootstrap protocol.  The target file is exclusively created and fsync'd. The
script cannot distinguish an absent lost file from a new group on a real
cluster and must never be used on one. For control group 0 the node must be
stopped; for a data group the live disposable fixture must report no such
group. It does not change existing files.
"""
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys

ROOT = Path('/work/fault-test')
MARKER = ROOT / 'DISPOSABLE-RAFT-FIXTURE'
BIN = Path('/work/pg-install/bin')


def main():
    if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or
            not Path('/.dockerenv').is_file() or
            not os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') or
            socket.gethostname() != os.environ['SHARDPG_TEST_CONTAINER_HOSTNAME']):
        raise SystemExit('Refusing: dedicated Docker environment and matching hostname required.')
    if (os.geteuid() == 0 or ROOT.is_symlink() or MARKER.is_symlink() or
            not MARKER.is_file() or MARKER.read_text().strip() != 'SHARDPG DISPOSABLE FAULT TEST ONLY'):
        raise SystemExit('Refusing: unmarked fixture or root user.')
    if len(sys.argv) != 3 or sys.argv[1] not in ('1', '2', '3'):
        raise SystemExit('Usage: fixture_seed_hardstate.py NODE GROUP')
    node_id, gid_text = int(sys.argv[1]), sys.argv[2]
    if not gid_text.isascii() or not gid_text.isdigit() or str(int(gid_text)) != gid_text:
        raise SystemExit('Invalid group id.')
    gid = int(gid_text)
    if gid > 9_999_999_999_999:
        raise SystemExit('Invalid group id.')
    node = ROOT / f'node{node_id}'
    if node.is_symlink() or not (node / 'PG_VERSION').is_file():
        raise SystemExit('Invalid fixture node.')
    if gid == 0:
        if (node / 'postmaster.pid').exists():
            raise SystemExit('Control group may only be seeded while this fixture node is stopped.')
    else:
        port = 18531 + node_id
        result = subprocess.run([
            str(BIN / 'psql'), '-X', '-w', '-h', '127.0.0.1', '-p', str(port),
            '-U', 'postgres', '-d', 'postgres', '-v', 'ON_ERROR_STOP=1', '-qAt',
            '-c', f'SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id={gid}',
        ], check=True, capture_output=True, text=True, timeout=30)
        if result.stdout.strip() != '0':
            raise SystemExit('Refusing to seed an existing or unknown group.')
    path = node / ('pg_raft_hardstate' if gid == 0 else f'pg_raft_hardstate.{gid}')
    payload = struct.pack('=IIqi4xqqqq', 0x52484654, 3, 0, 0, 0, 0, 0, 0)
    assert len(payload) == 56
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        remaining = memoryview(payload)
        while remaining:
            n = os.write(fd, remaining)
            if n <= 0:
                raise OSError('could not write complete test fixture state')
            remaining = remaining[n:]
        os.fsync(fd)
    finally:
        os.close(fd)
    dirfd = os.open(node, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(dirfd)
    finally:
        os.close(dirfd)
    print(f'TEST-ONLY preseed: node={node_id} group={gid} empty v3 hardstate; not product bootstrap')


if __name__ == '__main__':
    main()
