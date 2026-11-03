#!/usr/bin/env python3
"""OFFLINE RESEARCH PROTOTYPE.  NOT INTEGRATED WITH RAFT OR SHARDPGCTL.

Creates a ledger only as part of *this program's own* successful initdb of a
previously nonexistent PGDATA.  A trusted administrator supplies the cluster
and group identities: the manifest is not a quorum certificate and this tool
does not verify membership authorization.  PostgreSQL does NOT take this
tool's lock, so administrators must prevent concurrent server startup by
external means.  Reverting both ledger and anchor to an older valid copy is
not detectable locally.  Never use this prototype with an existing cluster.
"""

from __future__ import annotations

import argparse
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import struct
import subprocess
import sys
import uuid


class LedgerError(Exception):
    pass


LEDGER = 'pg_raft_identity_ledger.experimental'
ANCHOR = 'pg_raft_identity_anchor.experimental'
LOCK = 'pg_raft_identity_lock.experimental'
MAGIC = b'RLGDEXP1'
ANCHOR_MAGIC = b'RANCHXP1'
VERSION = 1
HEADER_BODY = struct.Struct('>8sIQH16s16s')  # magic, ver, system id, node, incarnation, cluster
RECORD_BODY = struct.Struct('>Qq16sH32H')     # sequence, group, generation, count, voters
ANCHOR_BODY = struct.Struct('>8sIQH16s16sQ32s')
DIGEST_SIZE = hashlib.sha256().digest_size
HEADER_SIZE = HEADER_BODY.size + DIGEST_SIZE
RECORD_SIZE = RECORD_BODY.size + DIGEST_SIZE
ANCHOR_SIZE = ANCHOR_BODY.size + DIGEST_SIZE
HARDSTATE = struct.Struct('@IIqi4xqqqq')
HS_MAGIC = 0x52484654
HS_VERSION = 3
MAX_VOTERS = 32

if HARDSTATE.size != 56:
    raise RuntimeError('unsupported native hardstate layout; do not use this prototype')


def digest(data: bytes) -> bytes:
    return hashlib.sha256(data).digest()


def sync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_all(fd: int, value: bytes) -> None:
    offset = 0
    while offset < len(value):
        written = os.write(fd, value[offset:])
        if written <= 0:
            raise OSError('short write with no progress')
        offset += written


def create_file(path: Path, data: bytes) -> None:
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    fd = os.open(path, flags, 0o600)
    try:
        write_all(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)


def read_regular(path: Path, limit: int) -> bytes:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or st.st_size > limit:
            raise LedgerError(f'invalid file type, link count, or size: {path}')
        data = bytearray()
        while len(data) < st.st_size:
            chunk = os.read(fd, st.st_size - len(data))
            if not chunk:
                raise LedgerError(f'truncated read: {path}')
            data.extend(chunk)
        if os.read(fd, 1):
            raise LedgerError(f'file changed during read: {path}')
        return bytes(data)
    finally:
        os.close(fd)


def uuid_bytes(value: str, label: str) -> bytes:
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError, TypeError):
        raise LedgerError(f'{label} must be a UUID') from None
    if parsed.int == 0:
        raise LedgerError(f'{label} must not be the zero UUID')
    return parsed.bytes


def voters_list(values: object, node_id: int) -> tuple[int, ...]:
    if not isinstance(values, list) or not 1 <= len(values) <= MAX_VOTERS:
        raise LedgerError('voters must contain 1..32 node IDs')
    if any(type(v) is not int or not 1 <= v < 65535 for v in values):
        raise LedgerError('voter IDs must be integers in 1..65534')
    voters = tuple(sorted(values))
    if len(set(voters)) != len(voters) or node_id not in voters:
        raise LedgerError('voters must be unique and include the local node')
    return voters


def read_system_identifier(pgdata: Path, pg_controldata: Path) -> int:
    env = dict(os.environ, LC_ALL='C', LANG='C')
    result = subprocess.run([str(pg_controldata), str(pgdata)], env=env,
                            check=False, text=True, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE)
    if result.returncode:
        raise LedgerError(f'pg_controldata failed: {result.stderr.strip()}')
    match = re.search(r'^Database system identifier:\s*(\d+)\s*$', result.stdout, re.M)
    if not match:
        raise LedgerError('pg_controldata did not report a database system identifier')
    value = int(match.group(1))
    if not 0 < value < 2**64:
        raise LedgerError('invalid database system identifier')
    return value


def require_stopped(pgdata: Path) -> None:
    # A missing pidfile is not a concurrency lock.  The operator must also
    # prevent a postmaster starting until this offline operation is complete.
    if os.path.lexists(pgdata / 'postmaster.pid'):
        raise LedgerError('postmaster.pid exists; offline operation refused')


@contextlib.contextmanager
def node_lock(pgdata: Path):
    fd = os.open(pgdata / LOCK, os.O_RDWR | os.O_NOFOLLOW)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:
            raise LedgerError('invalid ledger lock file')
        fcntl.flock(fd, fcntl.LOCK_EX)
        require_stopped(pgdata)
        yield
    finally:
        os.close(fd)


def encode_anchor(system_id: int, node_id: int, incarnation: bytes,
                  cluster: bytes, count: int, tail: bytes) -> bytes:
    body = ANCHOR_BODY.pack(ANCHOR_MAGIC, VERSION, system_id, node_id,
                            incarnation, cluster, count, tail)
    return body + digest(body)


def read_ledger(pgdata: Path, expected_system_id: int) -> tuple[dict, dict[int, dict], bytes]:
    # Read whole files with conservative limits.  No missing file is treated
    # as an empty ledger; an incomplete append also blocks future provisioning.
    if os.path.lexists(pgdata / (ANCHOR + '.next')):
        raise LedgerError('interrupted anchor update requires manual recovery')
    raw = read_regular(pgdata / LEDGER, 128 * 1024 * 1024)
    anchor = read_regular(pgdata / ANCHOR, ANCHOR_SIZE)
    if len(raw) < HEADER_SIZE or len(anchor) != ANCHOR_SIZE:
        raise LedgerError('truncated ledger or anchor')
    hb, hc = raw[:HEADER_BODY.size], raw[HEADER_BODY.size:HEADER_SIZE]
    if digest(hb) != hc:
        raise LedgerError('ledger header checksum mismatch')
    magic, ver, system_id, node_id, incarnation, cluster = HEADER_BODY.unpack(hb)
    if (magic != MAGIC or ver != VERSION or system_id != expected_system_id or
            not 1 <= node_id < 65535 or not any(incarnation) or not any(cluster)):
        raise LedgerError('ledger header identity/version mismatch')
    ab, ac = anchor[:ANCHOR_BODY.size], anchor[ANCHOR_BODY.size:]
    if digest(ab) != ac:
        raise LedgerError('anchor checksum mismatch')
    am, av, aid, anode, ainc, acluster, count, expected_tail = ANCHOR_BODY.unpack(ab)
    if ((am, av, aid, anode, ainc, acluster) !=
            (ANCHOR_MAGIC, VERSION, system_id, node_id, incarnation, cluster)):
        raise LedgerError('anchor identity/version mismatch')
    if len(raw) != HEADER_SIZE + count * RECORD_SIZE:
        raise LedgerError('ledger length differs from anchor; partial write or rollback')
    groups: dict[int, dict] = {}
    previous = hc
    for index in range(count):
        start = HEADER_SIZE + index * RECORD_SIZE
        body = raw[start:start + RECORD_BODY.size]
        checksum = raw[start + RECORD_BODY.size:start + RECORD_SIZE]
        if digest(previous + body) != checksum:
            raise LedgerError(f'ledger record {index + 1} checksum mismatch')
        seq, gid, generation, nvoters, *slots = RECORD_BODY.unpack(body)
        if seq != index + 1 or gid < 0 or not any(generation) or not 1 <= nvoters <= MAX_VOTERS:
            raise LedgerError(f'ledger record {index + 1} is malformed')
        voters = slots[:nvoters]
        if any(slots[nvoters:]) or voters != sorted(set(voters)) or any(v < 1 or v >= 65535 for v in voters) or node_id not in voters:
            raise LedgerError(f'ledger record {index + 1} has invalid voters')
        if gid in groups:
            raise LedgerError(f'duplicate group id {gid} in ledger')
        groups[gid] = {'generation': str(uuid.UUID(bytes=generation)), 'voters': voters}
        previous = checksum
    if previous != expected_tail:
        raise LedgerError('ledger tail differs from anchor')
    return ({'system_identifier': system_id, 'node_id': node_id,
             'node_incarnation': str(uuid.UUID(bytes=incarnation)),
             'cluster_id': str(uuid.UUID(bytes=cluster)), 'count': count}, groups, previous)


def append_record(pgdata: Path, identity: dict, group_id: int,
                  generation: bytes, voters: tuple[int, ...], previous: bytes) -> None:
    tmp = pgdata / (ANCHOR + '.next')
    if os.path.lexists(tmp):
        raise LedgerError('interrupted anchor update requires manual recovery')
    padded = list(voters) + [0] * (MAX_VOTERS - len(voters))
    body = RECORD_BODY.pack(identity['count'] + 1, group_id, generation, len(voters), *padded)
    tail = digest(previous + body)
    fd = os.open(pgdata / LEDGER, os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:
            raise LedgerError('invalid ledger file')
        write_all(fd, body + tail)
        os.fsync(fd)
    finally:
        os.close(fd)
    # A stale temp file is evidence of an interrupted operation. Never remove
    # it silently; an operator must inspect and recover the entire ledger.
    anchor = encode_anchor(identity['system_identifier'], identity['node_id'],
                           uuid_bytes(identity['node_incarnation'], 'node_incarnation'),
                           uuid_bytes(identity['cluster_id'], 'cluster_id'),
                           identity['count'] + 1, tail)
    create_file(tmp, anchor)
    os.replace(tmp, pgdata / ANCHOR)
    sync_dir(pgdata)


def hardstate_path(pgdata: Path, gid: int) -> Path:
    return pgdata / ('pg_raft_hardstate' if gid == 0 else f'pg_raft_hardstate.{gid}')


def verify_hardstates(pgdata: Path, groups: dict[int, dict]) -> None:
    # This prototype deliberately has no removal/tombstone protocol. An
    # already-seen group with no exact valid file is an error, never "new".
    for gid in groups:
        path = hardstate_path(pgdata, gid)
        raw = read_regular(path, HARDSTATE.size)
        if len(raw) != HARDSTATE.size:
            raise LedgerError(f'group {gid} hardstate is truncated')
        magic, version, term, vote, commit, applied, base, base_term = HARDSTATE.unpack(raw)
        if (magic != HS_MAGIC or version != HS_VERSION or term < 0 or
                not 0 <= vote < 65535 or min(commit, applied, base, base_term) < 0 or
                applied > commit or base > applied or base > commit or
                (base == 0) != (base_term == 0) or base_term > term):
            raise LedgerError(f'group {gid} hardstate is invalid')


def provision(pgdata: Path, pg_controldata: Path, manifest: dict,
              *, creating_fresh_control_group: bool = False) -> None:
    with node_lock(pgdata):
        system_id = read_system_identifier(pgdata, pg_controldata)
        identity, groups, previous = read_ledger(pgdata, system_id)
        if (type(manifest.get('system_identifier')) is not int or
                type(manifest.get('node_id')) is not int):
            raise LedgerError('manifest system_identifier and node_id must be integers')
        for key in ('system_identifier', 'node_id', 'node_incarnation', 'cluster_id'):
            if manifest.get(key) != identity[key]:
                raise LedgerError(f'manifest {key} does not match this node')
        gid = manifest.get('group_id')
        if type(gid) is not int or not 0 <= gid < 2**63:
            raise LedgerError('group_id must be an integer in 0..2^63-1')
        if gid == 0 and not creating_fresh_control_group:
            raise LedgerError('control group can only be initialized within fresh initdb bootstrap')
        if gid != 0 and 0 not in groups:
            raise LedgerError('node control-group bootstrap is incomplete')
        verify_hardstates(pgdata, groups)
        generation = uuid_bytes(manifest.get('group_generation'), 'group_generation')
        voters = voters_list(manifest.get('voters'), identity['node_id'])
        if gid in groups:
            raise LedgerError(f'group {gid} was already seen; never reinitialize it')
        path = hardstate_path(pgdata, gid)
        if os.path.lexists(path):
            raise LedgerError(f'hardstate already exists without ledger entry: {path}')
        append_record(pgdata, identity, gid, generation, voters, previous)
        # Entry is durable first. Any failure from here on leaves gid marked
        # seen and cannot be retried as a new group.
        create_file(path, HARDSTATE.pack(HS_MAGIC, HS_VERSION, 0, 0, 0, 0, 0, 0))
        sync_dir(pgdata)


def bootstrap_new(args: argparse.Namespace) -> None:
    target = Path(args.pgdata).absolute()
    if not 1 <= args.node_id < 65535:
        raise LedgerError('node-id must be in 1..65534')
    cluster = uuid_bytes(args.cluster_id, 'cluster_id')
    generation = uuid_bytes(args.group0_generation, 'group0_generation')
    try:
        voters = voters_list([int(x) for x in args.voters.split(',')], args.node_id)
    except ValueError:
        raise LedgerError('voters must be comma-separated node IDs') from None
    initdb = Path(args.pg_bin) / 'initdb'
    controldata = Path(args.pg_bin) / 'pg_controldata'
    # mkdir is the exclusive creation claim; a check followed by initdb would
    # accept a directory created by another actor in the intervening window.
    # A directory fd also detects straightforward directory replacement while
    # initdb runs. Administrators must still exclude all concurrent startup and
    # manipulation by trusted OS users.
    parentfd = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    dirfd = None
    try:
        try:
            os.mkdir(target.name, 0o700, dir_fd=parentfd)
        except FileExistsError:
            raise LedgerError('PGDATA already exists; prototype never adopts an existing directory') from None
        # Persist creation of PGDATA itself; syncing only inside that directory
        # does not durably establish its entry in its parent directory.
        os.fsync(parentfd)
        dirfd = os.open(target.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                        dir_fd=parentfd)
        created = os.fstat(dirfd)
        env = dict(os.environ, LC_ALL='C', LANG='C')
        result = subprocess.run([str(initdb), '-D', str(target), '--auth-local=trust',
                                 '--auth-host=reject', '--no-instructions'], env=env,
                                check=False)
        if result.returncode:
            raise LedgerError('initdb failed; preserve and inspect any partial PGDATA')
        observed = os.stat(target.name, dir_fd=parentfd, follow_symlinks=False)
        named = os.stat(target, follow_symlinks=False)
        if (not stat.S_ISDIR(observed.st_mode) or
                (observed.st_dev, observed.st_ino) != (created.st_dev, created.st_ino) or
                (named.st_dev, named.st_ino) != (created.st_dev, created.st_ino)):
            raise LedgerError('PGDATA directory changed during initdb')
    finally:
        if dirfd is not None:
            os.close(dirfd)
        os.close(parentfd)
    require_stopped(target)
    system_id = read_system_identifier(target, controldata)
    incarnation = uuid.uuid4().bytes
    hb = HEADER_BODY.pack(MAGIC, VERSION, system_id, args.node_id, incarnation, cluster)
    hc = digest(hb)
    create_file(target / LOCK, b'')
    create_file(target / LEDGER, hb + hc)
    create_file(target / ANCHOR, encode_anchor(system_id, args.node_id, incarnation, cluster, 0, hc))
    sync_dir(target)
    manifest = {'system_identifier': system_id, 'node_id': args.node_id,
                'node_incarnation': str(uuid.UUID(bytes=incarnation)),
                'cluster_id': str(uuid.UUID(bytes=cluster)), 'group_id': 0,
                'group_generation': str(uuid.UUID(bytes=generation)), 'voters': list(voters)}
    provision(target, controldata, manifest, creating_fresh_control_group=True)
    print(json.dumps({'status': 'experimental_offline_bootstrap_complete', **manifest}, sort_keys=True))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    new = sub.add_parser('bootstrap-new', help='experimental: run initdb on a nonexistent directory')
    new.add_argument('--pgdata', required=True)
    new.add_argument('--pg-bin', required=True)
    new.add_argument('--node-id', required=True, type=int)
    new.add_argument('--cluster-id', required=True)
    new.add_argument('--group0-generation', required=True)
    new.add_argument('--voters', required=True)
    add = sub.add_parser('provision-group', help='experimental offline local preparation; manifest is an operator attestation')
    add.add_argument('--pgdata', required=True)
    add.add_argument('--pg-controldata', required=True)
    add.add_argument('--manifest', required=True)
    show = sub.add_parser('verify', help='check offline ledger integrity, not Raft safety')
    show.add_argument('--pgdata', required=True)
    show.add_argument('--pg-controldata', required=True)
    args = parser.parse_args()
    try:
        if args.command == 'bootstrap-new':
            bootstrap_new(args)
        elif args.command == 'provision-group':
            manifest = json.loads(Path(args.manifest).read_text())
            if not isinstance(manifest, dict):
                raise LedgerError('manifest must be a JSON object')
            provision(Path(args.pgdata).absolute(), Path(args.pg_controldata), manifest)
            print('experimental_offline_provision_complete')
        else:
            pgdata = Path(args.pgdata).absolute()
            with node_lock(pgdata):
                identity, groups, _ = read_ledger(pgdata, read_system_identifier(pgdata, Path(args.pg_controldata)))
                if 0 not in groups:
                    raise LedgerError('node control-group bootstrap is incomplete')
                verify_hardstates(pgdata, groups)
                print(json.dumps({'identity': identity, 'groups': groups,
                                  'warning': 'experimental integrity check only; no Raft authorization or rollback proof'}, sort_keys=True))
    except (LedgerError, OSError, ValueError, json.JSONDecodeError) as exc:
        print(f'ERROR: {exc}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
