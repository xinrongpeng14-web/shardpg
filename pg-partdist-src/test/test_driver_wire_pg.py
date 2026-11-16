"""Exercise the real C wire decoder in an explicitly disposable PG instance.

Requires a test-only shared object exporting the production decoder and a
running PostgreSQL instance. This is not a Raft/quorum/fault safety test.
"""
import hashlib
import json
import os
import struct
import subprocess

psql = os.environ["PSQL"]
host = os.environ.get("PGHOST", "127.0.0.1")
port = os.environ["PGPORT"]
library = os.environ["DTX_WIRE_TEST_LIBRARY"]
base = [psql, "-X", "-h", host, "-p", port, "-U", "postgres", "-d",
        "postgres", "-v", "ON_ERROR_STOP=1", "-At"]


def sql(statement):
    return subprocess.run(base + ["-c", statement], capture_output=True, text=True)


def crc32c(data):
    crc = 0xffffffff
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ (0x82f63b78 if crc & 1 else 0)
    return crc ^ 0xffffffff


def u16(n): return struct.pack(">H", n)
def u32(n): return struct.pack(">I", n)
def u64(n): return struct.pack(">Q", n)


def branch(node, sysid, incarnation, db, kind, flags, gid, shards):
    return (u32(node) + u64(sysid) + bytes([incarnation]) * 16 + u32(db) +
            bytes([kind, flags]) + u16(len(shards)) + u16(len(gid)) + gid +
            b"".join(u64(s) for s in shards))


def frame(kind, branches, tail=b"", driver_gid=b"driver"):
    wire = bytearray(b"DTS1" + bytes([1, kind]) + b"\0\0" + b"\0" * 8 +
                     bytes([1]) * 16 + bytes([2]) * 16 + u64(21) + u64(3) +
                     u64(81) + bytes([3]) * 16 + u32(1) + u64(11) +
                     bytes([4]) * 16 + u32(5) + u16(len(driver_gid)) +
                     u16(len(branches)) + driver_gid)
    if kind != 7:
        wire.extend(tail[:32])
        tail = tail[32:]
    wire.extend(b"".join(branches))
    wire.extend(tail)
    wire[8:12] = u32(len(wire))
    wire[12:16] = u32(crc32c(wire))
    return bytes(wire)


assert "'" not in library
r = sql("CREATE OR REPLACE FUNCTION public.wire_decode(bytea) RETURNS jsonb "
        "LANGUAGE C IMMUTABLE STRICT AS '" + library +
        "', 'pg_partdist_dtx_driver_wire_decode'")
assert r.returncode == 0, r.stderr
r = sql("CREATE OR REPLACE FUNCTION public.wire_roundtrip(bytea) RETURNS bytea "
        "LANGUAGE C STRICT AS '" + library + "', 'test_dtx_wire_roundtrip'")
assert r.returncode == 0, r.stderr
r = sql("CREATE OR REPLACE FUNCTION public.wire_bad_encoder() RETURNS void "
        "LANGUAGE C AS '" + library + "', 'test_dtx_wire_encoder_invalid'")
assert r.returncode == 0, r.stderr
assert sql("SELECT public.wire_bad_encoder()").returncode != 0

b1 = branch(1, 11, 4, 5, 1, 3, b"driver", [11, 12])
b2 = branch(2, 22, 5, 5, 1, 0, b"branch", [13])
prepare = frame(7, [b1, b2])
seal = hashlib.sha256(prepare).digest()
vote = frame(8, [b2], seal + u64(420) + bytes([7]) * 32)
choice = frame(9, [], seal)
final = frame(10, [], seal + bytes([1]) + bytes(7) + u64(42))
max_branches = [branch(1, 11, 4, 5, 1, 3, b"driver", [11])]
max_branches.extend(branch(node, 20 + node, 5, 5, 1, 0,
                           ("branch%d" % node).encode(), [node + 100])
                    for node in range(2, 257))
max_frame = frame(7, max_branches)


def decode(wire):
    return sql("SELECT public.wire_decode(decode('" + wire.hex() + "','hex'))::text")


for name, wire, kind in [("set", prepare, 7), ("vote", vote, 8),
                         ("choice", choice, 9), ("final", final, 10)]:
    result = decode(wire)
    assert result.returncode == 0, (name, result.stderr)
    value = json.loads(result.stdout)
    encoded = sql("SELECT encode(public.wire_roundtrip(decode('" + wire.hex() +
                  "','hex')),'hex')")
    assert encoded.returncode == 0 and encoded.stdout.strip() == wire.hex(), encoded.stderr
    assert value["kind"] == kind and value["seal"] == seal.hex()
    if name == "set":
        assert len(value["participants"]) == 2
        assert value["participants"][0]["shards"] == [11, 12]
        assert value["participants"][0]["local_nonshard_writes"]
    if name == "vote":
        assert value["native_xid"] == 420 and value["participants"][0]["node"] == 2
    if name == "final":
        assert value["verdict"] == 1 and value["commit_ts"] == 42
    print(name, "pass", value["digest"])

max_result = decode(max_frame)
assert max_result.returncode == 0, max_result.stderr
assert len(json.loads(max_result.stdout)["participants"]) == 256
max_roundtrip = sql("SELECT encode(public.wire_roundtrip(decode('" +
                    max_frame.hex() + "','hex')),'hex')")
assert max_roundtrip.returncode == 0 and max_roundtrip.stdout.strip() == max_frame.hex()
print("maximum", "pass", "256 branches and 256 shards")

full_xid = (7 << 32) | 420
full_vote = frame(8, [b2], seal + u64(full_xid) + bytes([7]) * 32)
full_result = decode(full_vote)
assert full_result.returncode == 0, full_result.stderr
assert json.loads(full_result.stdout)['native_xid'] == full_xid
print('native-full-xid', 'pass', full_xid)

corrupt = bytearray(prepare)
corrupt[-1] ^= 1
wide_gxid = bytearray(prepare)
wide_gxid[64:72] = u64(1 << 63)
wide_gxid[12:16] = bytes(4)
wide_gxid[12:16] = u32(crc32c(wide_gxid))
bad_cases = [("truncated", prepare[:-1]), ("crc", bytes(corrupt)),
             ("gxid-overflow", bytes(wide_gxid)),
             ("unordered", frame(7, [b2, b1])),
             ("duplicate", frame(7, [b1, b1])),
             ("too-many-branches", frame(7, [b1] * 257)),
             ("ddl-without-shard", frame(7, [branch(1, 11, 4, 5, 3, 1, b"driver", [])])),
             ("no-driver", frame(7, [b2])),
             ("trailing", frame(9, [], seal + b"x")),
             ("bad-vote-xid", frame(8, [b2], seal + u64(1) + bytes([7]) * 32)),
             ("bad-full-xid-low-bits", frame(8, [b2], seal + u64((7 << 32) | 1) + bytes([7]) * 32)),
             ("bad-final", frame(10, [], seal + bytes([2]) + bytes(7) + u64(42)))]
for name, wire in bad_cases:
    result = decode(wire)
    assert result.returncode != 0, (name, result.stdout)
    print(name, "rejected", result.stderr.strip().splitlines()[0])
print("PASS: real PG decoder only; no Raft authorization, quorum, crash or deployment claim")
