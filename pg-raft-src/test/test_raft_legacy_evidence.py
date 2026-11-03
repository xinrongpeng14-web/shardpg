#!/usr/bin/env python3
"""Offline legacy audit fixtures. No PostgreSQL server or user PGDATA is touched."""

import json
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import unittest
import zlib


ROOT = Path(__file__).resolve().parents[1]
TOOL = ROOT / "tools" / "raft_legacy_evidence.py"
UUID = bytes(range(1, 17))


def be32(n):
    return struct.pack(">I", n)


def be64(n):
    return struct.pack(">Q", n)


def crc32c(data):
    crc = 0xFFFFFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ (0x82F63B78 if crc & 1 else 0)
    return (~crc) & 0xFFFFFFFF


def make_node(root, node, sid, group=11, parwal=True):
    data = root / f"node{node}"
    data.mkdir()
    (data / "fixture_sid").write_text(str(sid))
    identity = bytearray(304)
    identity[:8] = b"RCLID002"
    struct.pack_into("<I", identity, 8, 2)
    struct.pack_into("<Q", identity, 12, sid)
    struct.pack_into("<I", identity, 20, node)
    identity[24:40] = UUID
    struct.pack_into("<I", identity, 40, 3)
    struct.pack_into("<III", identity, 44, 1, 2, 3)
    struct.pack_into("<I", identity, 300, zlib.crc32(identity[:300]))
    (data / "pg_raft_cluster_identity").write_bytes(identity)

    header = bytearray(40)
    header[:8] = b"RSIDX001"
    header[8:12] = be32(1)
    header[12:20] = be64(sid)
    header[20:28] = sid.to_bytes(8, "little")
    header[28:36] = node.to_bytes(8, "little")
    header[36:40] = be32(zlib.crc32(header[:36]))
    seq = bytearray(24)
    seq[:8] = be64(1)
    seq[8:16] = be64(group)
    seq[16:20] = header[36:40]
    seq[20:24] = be32(zlib.crc32(header + seq[:20]))
    anchor = bytearray(24)
    anchor[:8] = b"RSANC001"
    anchor[8:16] = be64(1)
    anchor[16:20] = seq[20:24]
    anchor[20:24] = be32(zlib.crc32(header + anchor[:20]))
    (data / "pg_raft_seen_index.experimental").write_bytes(header + seq)
    (data / "pg_raft_seen_anchor.experimental").write_bytes(anchor)
    (data / "pg_raft_seen_index.lock.experimental").write_bytes(b"")

    marker = bytearray(32)
    struct.pack_into("<IIQq", marker, 0, 0x5253454E, 1, sid, group)
    struct.pack_into("<I", marker, 24, crc32c(marker[:24]))
    (data / f"pg_raft_seen.{group}").write_bytes(marker)
    hs = bytearray(56)
    struct.pack_into("<IIq", hs, 0, 0x52484654, 3, 2)
    struct.pack_into("<i", hs, 16, 1)
    struct.pack_into("<qqqq", hs, 24, 1, 1, 0, 0)
    (data / f"pg_raft_hardstate.{group}").write_bytes(hs)

    payload = dict(partition_lsn=1, orig_lsn="0/10", rmid=3, info=4,
                   flags=1, gxid=9, nbytes=4)
    raw = dict(partition_lsn=1, orig_lsn="0/10", rmid=3, info=4,
               flags=1, gxid=9, data_hex="01020304")
    row = dict(index=1, term=2, op="OP_PARWAL" if parwal else "OP_NOOP",
               payload=payload if parwal else {}, committed=True,
               parwal=raw if parwal else None)
    evidence = dict(format="pg-raft-legacy-sql-evidence-v1", group_id=group,
                    system_identifier=sid, node_id=node, raft_enabled="off",
                    prepared_count=0, dtx_pending_count=0, members=[1, 2, 3],
                    partition_flush_lsn=1, raft_log=[row], snapshot=None)
    sql = root / f"node{node}.json"
    sql.write_text(json.dumps(evidence))
    return data, sql


class LegacyAuditTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.control = self.root / "pg_controldata"
        self.control.write_text("#!/usr/bin/env python3\n"
                                "from pathlib import Path\nimport sys\n"
                                "sid=(Path(sys.argv[1])/'fixture_sid').read_text().strip()\n"
                                "print('Database system identifier: '+sid)\n"
                                "print('Database cluster state: shut down')\n")
        self.control.chmod(0o700)

    def run_audit(self, *sources, group=11, report=None):
        cmd = [sys.executable, str(TOOL), "audit", "--group-id", str(group),
               "--pg-controldata", str(self.control)]
        for node, (data, sql) in enumerate(sources, 1):
            cmd.extend(["--node", str(node), str(data), str(sql)])
        if report:
            cmd.extend(["--report", str(report)])
        run = subprocess.run(cmd, capture_output=True, text=True)
        return run, json.loads(run.stdout) if run.stdout.strip() else None

    def test_consistent_visible_prefix_still_refuses_import(self):
        sources = [make_node(self.root, i, 100 + i) for i in (1, 2, 3)]
        run, audit = self.run_audit(*sources, report=self.root / "report.json")
        self.assertEqual(run.returncode, 1, run.stderr)
        self.assertEqual(audit["status"], "refused")
        self.assertEqual(audit["errors"], [])
        self.assertEqual(audit["visible_prefix"]["matching_visible_entries"], 1)
        self.assertIn("independent_original_acknowledged_log_history", audit["missing_proofs"])
        self.assertFalse(any(p.name.startswith("pg_raft_durable_log")
                             for data, _ in sources for p in data.iterdir()))
        self.assertTrue((self.root / "report.json").is_file())

    def test_missing_identity_and_missing_hardstate_are_specific(self):
        data, sql = make_node(self.root, 1, 101)
        original_identity = (data / "pg_raft_cluster_identity").read_bytes()
        (data / "pg_raft_cluster_identity").unlink()
        _, audit = self.run_audit((data, sql))
        self.assertEqual(audit["errors"][0]["code"], "identity_missing")
        self.assertIn("controlled_legacy_cluster_identity_enrollment", audit["missing_proofs"])
        # Restore only the test fixture bytes; no audit operation mutates PGDATA.
        second, _ = make_node(self.root, 2, 102)
        (data / "pg_raft_cluster_identity").write_bytes(
            (second / "pg_raft_cluster_identity").read_bytes())
        _, audit = self.run_audit((data, sql))
        self.assertEqual(audit["errors"][0]["code"], "identity_mismatch")
        (data / "pg_raft_cluster_identity").write_bytes(original_identity)
        # An independently existing journal is never treated as legacy input.
        (data / "pg_raft_durable_log.11").write_bytes(b"evidence")
        _, audit = self.run_audit((data, sql))
        self.assertEqual(audit["errors"][0]["code"], "journal_or_manifest_present")
        (data / "pg_raft_durable_log.11").unlink()
        (data / "pg_raft_hardstate.11").unlink()
        _, audit = self.run_audit((data, sql))
        self.assertEqual(audit["errors"][0]["code"], "hardstate_missing")

    def test_hardstate_commit_gap_and_parwal_mismatch(self):
        data, sql = make_node(self.root, 1, 101)
        hs = bytearray((data / "pg_raft_hardstate.11").read_bytes())
        struct.pack_into("<q", hs, 24, 2)
        (data / "pg_raft_hardstate.11").write_bytes(hs)
        _, audit = self.run_audit((data, sql))
        self.assertEqual(audit["errors"][0]["code"], "committed_log_missing")
        struct.pack_into("<q", hs, 24, 1)
        (data / "pg_raft_hardstate.11").write_bytes(hs)
        doc = json.loads(sql.read_text())
        doc["raft_log"][0]["parwal"]["data_hex"] = "01"
        sql.write_text(json.dumps(doc))
        _, audit = self.run_audit((data, sql))
        self.assertEqual(audit["errors"][0]["code"], "parwal_mismatch")

    def test_prepared_and_live_source_refused(self):
        data, sql = make_node(self.root, 1, 101)
        doc = json.loads(sql.read_text())
        doc["prepared_count"] = 1
        sql.write_text(json.dumps(doc))
        _, audit = self.run_audit((data, sql))
        self.assertEqual(audit["errors"][0]["code"], "prepared_xacts_present")
        doc["prepared_count"] = 0
        sql.write_text(json.dumps(doc))
        (data / "postmaster.pid").write_text("fixture")
        _, audit = self.run_audit((data, sql))
        self.assertEqual(audit["errors"][0]["code"], "live_pgdata")

    def test_cross_node_conflict_detected(self):
        a = make_node(self.root, 1, 101)
        b = make_node(self.root, 2, 102)
        doc = json.loads(b[1].read_text())
        doc["raft_log"][0]["parwal"]["data_hex"] = "05060708"
        b[1].write_text(json.dumps(doc))
        _, audit = self.run_audit(a, b)
        self.assertEqual(audit["errors"][0]["code"], "cross_node_log_conflict")

    def test_report_cannot_be_written_inside_pgdata(self):
        data, sql = make_node(self.root, 1, 101)
        run, _ = self.run_audit((data, sql), report=data / "audit.json")
        self.assertEqual(run.returncode, 2)
        self.assertEqual(json.loads(run.stderr)["code"], "report_inside_pgdata")
        self.assertFalse((data / "audit.json").exists())


if __name__ == "__main__":
    unittest.main()
