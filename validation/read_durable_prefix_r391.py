"""Read-only retained-prefix evidence with the production manifest lock.

Checks file/event CRC and identity before recording descriptor hashes. This is
an evidence reader, not a replacement for production membership/replay checks.
It never repairs a tail, truncates a file or imports a snapshot.
"""
import fcntl
import hashlib
import pathlib
import struct
import time
import uuid
import zlib


def prefix(directory, group, node, cluster):
    directory = pathlib.Path(directory)
    with (directory/f'.raft-group-{group:016x}.lock').open('rb') as lock:
        end = time.monotonic()+30
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                assert time.monotonic() < end, 'independent journal lock unavailable'
                time.sleep(.02)
        data = (directory/f'pg_raft_durable_log.{group}').read_bytes()
    version = 4 if group else 3
    header = 64 if group else 52
    assert len(data) >= header and data[:8] == f'SRLOG00{version}'.encode()
    assert struct.unpack_from('<IIQQ', data, 8) == (version, 0, group, group+1)
    assert data[32:48] == uuid.UUID(cluster).bytes
    assert zlib.crc32(data[:header-4]) == struct.unpack_from('<I', data, header-4)[0]
    identity = data[32:48]+data[16:32]
    if group:
        local_node, incarnation = struct.unpack_from('<IQ', data, 48)
        assert local_node == node and incarnation > 0
        identity += data[48:60]
    entries = {}
    captures = {}
    commit = 0
    offset = header
    sequence = 1
    config = None
    while offset < len(data):
        assert len(data)-offset >= 44, 'partial event header'
        magic, kind, seq, index, term, length, flags, crc = struct.unpack_from('<IIQQQIII', data, offset)
        assert magic == 0x314c4452 and seq == sequence
        assert offset+44+length <= len(data), 'partial event payload'
        payload = data[offset+44:offset+44+length]
        assert zlib.crc32(identity+data[offset:offset+40]+payload) == crc, 'event CRC/identity mismatch'
        assert flags == 0
        offset += 44+length
        sequence += 1
        if kind == 1:
            assert index == len(entries)+1 and term > 0
            entries[index] = [term, hashlib.sha256(payload).hexdigest()]
        elif kind == 2:
            assert not length and not term and commit <= index < len(entries)
            entries = {k: v for k, v in entries.items() if k <= index}
        elif kind == 3:
            assert not length and not term and commit < index <= len(entries)
            commit = index
        elif kind == 4:
            raise AssertionError('full state snapshot needs a separate evidence reader')
        elif kind == 5:
            assert not length and index == len(entries) and term == commit
        elif kind == 6:
            assert length and 0 < index <= commit and entries[index][0] == term
            config = {'index': index, 'term': term, 'sha256': hashlib.sha256(payload).hexdigest()}
        elif kind == 7:
            assert group and seq == 1 and length and not index and not term
        elif kind == 8:
            assert group and length and index > 0 and term > 0 and index not in captures
            captures[index] = [term, hashlib.sha256(payload).hexdigest()]
        elif kind == 9:
            assert not length and index in captures and captures[index][0] == term
            del captures[index]
        else:
            raise AssertionError(('unknown durable event', kind))
    return {'commit': commit, 'entries': {k: v for k, v in entries.items() if k <= commit},
            'configuration_checkpoint': config, 'unresolved_ingress': captures,
            'header_sha256': hashlib.sha256(data[:header]).hexdigest(),
            'file_bytes': len(data), 'verified_events': sequence-1}
