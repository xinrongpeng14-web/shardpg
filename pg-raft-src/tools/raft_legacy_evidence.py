#!/usr/bin/env python3
"""Read-only forensic audit of a stopped, pre-journal Raft group.

This tool cannot enroll a legacy PGDATA or create an RDL. SQL raft_log was
transactional and could lose an acknowledged entry on rollback. Even a
continuous SQL projection has no proof of the original acknowledged tail or
of committed membership. The audit reports what can be checked and the
missing proofs required before a separate, controlled upgrade can exist.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import struct
import subprocess
import sys
import zlib


FORMAT = "pg-raft-legacy-sql-evidence-v1"
MAX_SQL_BYTES = 128 * 1024 * 1024
MAX_FILE_BYTES = 16 * 1024 * 1024
RCI_SIZE = 48 + 64 * 4
RSI_HEADER = 40
RSI_RECORD = 24
RSI_ANCHOR = 24
HARDSTATE_MAGIC = 0x52484654
SEEN_MAGIC = 0x5253454E


class AuditError(Exception):
    def __init__(self, code, detail):
        super().__init__(detail)
        self.code = code
        self.detail = detail


def require(condition, code, detail):
    if not condition:
        raise AuditError(code, detail)


def integer(value, code, lower=0, upper=(1 << 63) - 1):
    require(type(value) is int and lower <= value <= upper, code,
            f"expected integer in [{lower}, {upper}], got {value!r}")
    return value


def crc32c(data):
    crc = 0xFFFFFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ (0x82F63B78 if crc & 1 else 0)
    return (~crc) & 0xFFFFFFFF


def read_regular(directory, name, limit=MAX_FILE_BYTES):
    """Open relative to the checked directory without following a file link."""
    dirfd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=dirfd)
        try:
            before = os.fstat(fd)
            named = os.stat(name, dir_fd=dirfd, follow_symlinks=False)
            require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1 and
                    before.st_dev == named.st_dev and before.st_ino == named.st_ino,
                    "unsafe_file", f"{directory}/{name} is not a unique regular file")
            require(0 <= before.st_size <= limit, "invalid_file_size",
                    f"{directory}/{name} size {before.st_size} is outside audit limit")
            data = bytearray()
            while len(data) < before.st_size:
                part = os.read(fd, min(1024 * 1024, before.st_size - len(data)))
                require(part, "short_file_read", f"{directory}/{name} changed during read")
                data.extend(part)
            after = os.fstat(fd)
            named = os.stat(name, dir_fd=dirfd, follow_symlinks=False)
            require((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) ==
                    (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns) and
                    (after.st_dev, after.st_ino) == (named.st_dev, named.st_ino),
                    "file_changed", f"{directory}/{name} changed during read")
            return bytes(data)
        finally:
            os.close(fd)
    finally:
        os.close(dirfd)


def refuse_pgdata_output(path):
    """Evidence output must never initialize or replace a file in PGDATA."""
    resolved = path.resolve()
    require(not (resolved.name.startswith("pg_raft_") or
                 resolved.name.startswith(".raft-group-")),
            "reserved_output_name", "evidence output cannot use a Raft state filename")
    for parent in resolved.parents:
        require(not os.path.lexists(parent / "PG_VERSION"),
                "output_inside_pgdata", f"evidence output is inside PGDATA {parent}")


def controlled_pgdata(pgdata, controldata):
    require(pgdata.is_absolute() and pgdata.is_dir() and not pgdata.is_symlink(),
            "invalid_pgdata", f"PGDATA must be a real absolute directory: {pgdata}")
    require(not os.path.lexists(pgdata / "postmaster.pid"), "live_pgdata",
            f"{pgdata}/postmaster.pid exists; stop the isolated source first")
    try:
        run = subprocess.run([str(controldata), str(pgdata)],
                             env=dict(os.environ, LC_ALL="C"), text=True,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             timeout=20, check=False)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise AuditError("controldata_failed", str(exc)) from exc
    require(run.returncode == 0, "controldata_failed", run.stderr.strip())
    sid = re.search(r"^Database system identifier:\s*(\d+)\s*$", run.stdout, re.M)
    state = re.search(r"^Database cluster state:\s*(.+?)\s*$", run.stdout, re.M)
    require(sid is not None and state is not None, "controldata_invalid",
            "pg_controldata omitted system identifier or cluster state")
    require(state.group(1) == "shut down", "source_not_quiescent",
            f"pg_controldata reports {state.group(1)!r}; require clean shutdown")
    return integer(int(sid.group(1)), "invalid_system_id", 1, (1 << 64) - 1)


def inspect_identity(pgdata, sid, node_id):
    try:
        raw = read_regular(pgdata, "pg_raft_cluster_identity", RCI_SIZE)
    except FileNotFoundError as exc:
        raise AuditError("identity_missing", "no validated cluster identity; legacy enrollment needs cross-node proof") from exc
    require(len(raw) == RCI_SIZE and raw[:8] == b"RCLID002" and
            struct.unpack_from("<I", raw, 8)[0] == 2 and
            struct.unpack_from("<I", raw, RCI_SIZE - 4)[0] == zlib.crc32(raw[:-4]),
            "identity_invalid", "cluster identity size, version, or checksum invalid")
    actual_sid = struct.unpack_from("<Q", raw, 12)[0]
    actual_node = struct.unpack_from("<I", raw, 20)[0]
    require((actual_sid, actual_node) == (sid, node_id), "identity_mismatch",
            f"identity binds system {actual_sid}, node {actual_node}; expected {sid}, {node_id}")
    uuid = raw[24:40]
    require(any(uuid), "identity_invalid", "cluster UUID is zero")
    n = struct.unpack_from("<I", raw, 40)[0]
    require(1 <= n <= 32, "identity_invalid", f"invalid bootstrap voter count {n}")
    voters = list(struct.unpack_from("<" + "I" * 64, raw, 44))
    require(all(1 <= v < 65535 for v in voters[:n]) and
            voters[:n] == sorted(set(voters[:n])) and not any(voters[n:]),
            "identity_invalid", "bootstrap voters are invalid or unused slots are nonzero")
    return uuid, voters[:n], hashlib.sha256(raw).hexdigest()


def inspect_history(pgdata, sid, node_id, group_id):
    if os.path.lexists(pgdata / "pg_raft_seen_anchor.next.experimental"):
        raise AuditError("history_interrupted", "pending seen-index anchor exists")
    try:
        header = read_regular(pgdata, "pg_raft_seen_index.experimental")
        anchor = read_regular(pgdata, "pg_raft_seen_anchor.experimental", RSI_ANCHOR)
        read_regular(pgdata, "pg_raft_seen_index.lock.experimental", 4096)
    except FileNotFoundError as exc:
        raise AuditError("history_missing", f"node history component missing: {exc.filename}") from exc
    incarnation = sid.to_bytes(8, "little") + node_id.to_bytes(8, "little")
    require(len(header) >= RSI_HEADER and header[:8] == b"RSIDX001" and
            int.from_bytes(header[8:12], "big") == 1 and
            int.from_bytes(header[12:20], "big") == sid and
            header[20:36] == incarnation and
            int.from_bytes(header[36:40], "big") == zlib.crc32(header[:36]),
            "history_invalid", "seen-index header identity/checksum invalid")
    require(len(anchor) == RSI_ANCHOR and anchor[:8] == b"RSANC001" and
            int.from_bytes(anchor[20:24], "big") == zlib.crc32(header[:40] + anchor[:20]),
            "history_invalid", "seen-index anchor invalid")
    count = int.from_bytes(anchor[8:16], "big")
    require(count <= 65536 and len(header) == RSI_HEADER + count * RSI_RECORD,
            "history_invalid", "seen-index count/file size mismatch")
    chain = int.from_bytes(header[36:40], "big")
    observed = set()
    for i in range(count):
        r = header[RSI_HEADER + i * RSI_RECORD:RSI_HEADER + (i + 1) * RSI_RECORD]
        seq = int.from_bytes(r[0:8], "big")
        gid = int.from_bytes(r[8:16], "big")
        prev = int.from_bytes(r[16:20], "big")
        actual = int.from_bytes(r[20:24], "big")
        require(seq == i + 1 and 0 <= gid <= (1 << 63) - 1 and
                prev == chain and actual == zlib.crc32(header[:40] + r[:20]) and
                gid not in observed, "history_invalid", f"invalid seen-index record {i + 1}")
        observed.add(gid)
        chain = actual
    require(chain == int.from_bytes(anchor[16:20], "big"),
            "history_invalid", "seen-index anchor tail mismatch")
    require(group_id in observed, "group_history_missing",
            f"group {group_id} absent from local durable history")
    return count


def inspect_marker(pgdata, sid, group_id):
    name = "pg_raft_seen" if group_id == 0 else f"pg_raft_seen.{group_id}"
    try:
        raw = read_regular(pgdata, name, 32)
    except FileNotFoundError as exc:
        raise AuditError("seen_marker_missing", f"group witness {name} missing") from exc
    require(len(raw) == 32 and
            struct.unpack_from("<IIQq", raw, 0) == (SEEN_MAGIC, 1, sid, group_id) and
            struct.unpack_from("<I", raw, 24)[0] == crc32c(raw[:24]),
            "seen_marker_invalid", f"{name} identity or CRC32C invalid")
    return hashlib.sha256(raw).hexdigest()


def inspect_hardstate(pgdata, group_id):
    name = "pg_raft_hardstate" if group_id == 0 else f"pg_raft_hardstate.{group_id}"
    try:
        raw = read_regular(pgdata, name, 64)
    except FileNotFoundError as exc:
        raise AuditError("hardstate_missing", f"{name} missing; cannot infer an empty group") from exc
    require(len(raw) in (32, 40, 56), "hardstate_invalid",
            f"{name} has unsupported length {len(raw)}")
    magic, version = struct.unpack_from("<II", raw)
    require(magic == HARDSTATE_MAGIC and (version, len(raw)) in
            ((1, 32), (2, 40), (3, 56)), "hardstate_invalid",
            f"{name} has invalid magic/version/length")
    term = struct.unpack_from("<q", raw, 8)[0]
    vote = struct.unpack_from("<i", raw, 16)[0]
    commit = struct.unpack_from("<q", raw, 24)[0]
    applied = struct.unpack_from("<q", raw, 32)[0] if version >= 2 else 0
    base = struct.unpack_from("<q", raw, 40)[0] if version >= 3 else 0
    base_term = struct.unpack_from("<q", raw, 48)[0] if version >= 3 else 0
    require(term >= 0 and 0 <= vote < 65535 and commit >= 0 and
            0 <= applied <= commit and 0 <= base <= applied and
            (base == 0) == (base_term == 0) and 0 <= base_term <= term,
            "hardstate_invalid", f"{name} has impossible progress/term values")
    return dict(version=version, term=term, voted_for=vote, commit=commit,
                applied=applied, base=base, base_term=base_term,
                sha256=hashlib.sha256(raw).hexdigest())


def validate_parwal(payload, record, index):
    require(type(payload) is dict and type(record) is dict,
            "parwal_missing", f"OP_PARWAL index {index} lacks payload or raw record")
    plsn = integer(payload.get("partition_lsn"), "parwal_payload_invalid", 1)
    integer(record.get("partition_lsn"), "parwal_record_invalid", 1)
    require(record["partition_lsn"] == plsn, "parwal_mismatch",
            f"index {index} has different ParWAL sequence in payload and file")
    require(type(record.get("data_hex")) is str and
            re.fullmatch(r"[0-9a-f]+", record["data_hex"]) is not None and
            len(record["data_hex"]) % 2 == 0, "parwal_record_invalid",
            f"index {index} raw ParWAL bytes missing or malformed")
    # Both metadata and bytes are checked; RLE1 must contain these exact raw
    # hex bytes, not a fabricated PG WAL stream or a ParWAL position alone.
    for key in ("orig_lsn", "rmid", "info", "flags", "gxid"):
        require(key in payload and key in record and payload[key] == record[key],
                "parwal_mismatch", f"index {index} {key} differs from raw ParWAL record")
    nbytes = integer(payload.get("nbytes"), "parwal_payload_invalid")
    require(nbytes == len(record["data_hex"]) // 2, "parwal_mismatch",
            f"index {index} payload byte count differs from raw ParWAL")
    for key in ("rmid", "info", "flags", "gxid"):
        integer(record[key], "parwal_record_invalid", -(1 << 63), (1 << 63) - 1)
    require(type(record["orig_lsn"]) is str and
            re.fullmatch(r"[0-9A-Fa-f]+/[0-9A-Fa-f]+", record["orig_lsn"]) is not None,
            "parwal_record_invalid", f"index {index} orig_lsn is invalid")
    return plsn


def inspect_sql(path, group_id, sid, node_id, hardstate):
    try:
        raw = read_regular(path.parent, path.name, MAX_SQL_BYTES)
    except FileNotFoundError as exc:
        raise AuditError("sql_evidence_missing", f"SQL evidence file missing: {path}") from exc
    try:
        evidence = json.loads(raw)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise AuditError("sql_evidence_invalid", str(exc)) from exc
    require(type(evidence) is dict and evidence.get("format") == FORMAT and
            evidence.get("group_id") == group_id, "sql_evidence_invalid",
            "SQL export format/group does not match requested group")
    require(evidence.get("system_identifier") == sid and
            evidence.get("node_id") == node_id,
            "sql_source_mismatch", "SQL export belongs to another PostgreSQL node")
    require(evidence.get("raft_enabled") == "off", "raft_not_disabled",
            "SQL was captured while pg_raft.raft_enabled was not explicitly off")
    require(integer(evidence.get("prepared_count"), "prepared_unknown") == 0,
            "prepared_xacts_present", "pg_prepared_xacts is nonempty")
    require(integer(evidence.get("dtx_pending_count"), "dtx_unknown") == 0,
            "dtx_pending", "unresolved distributed transactions exist")
    rows = evidence.get("raft_log")
    require(type(rows) is list, "sql_evidence_invalid", "raft_log array missing")
    require(len(rows) <= 1000000, "sql_evidence_invalid", "too many raft_log rows")
    expected = hardstate["base"] + 1
    previous_term = hardstate["base_term"]
    parwal_plsns = set()
    entries = []
    for row in rows:
        require(type(row) is dict, "sql_log_invalid", "raft_log row is not an object")
        idx = integer(row.get("index"), "sql_log_invalid", 1)
        term = integer(row.get("term"), "sql_log_invalid", 1)
        require(idx == expected, "sql_log_gap",
                f"expected index {expected}, found {idx}; visible SQL history is incomplete")
        require(previous_term <= term <= hardstate["term"], "sql_log_term_invalid",
                f"index {idx} has term {term} outside nondecreasing history")
        op = row.get("op")
        payload = row.get("payload")
        require(type(op) is str and 0 < len(op.encode("utf-8")) < 32 and
                type(payload) is dict and
                len(json.dumps(payload, ensure_ascii=False).encode("utf-8")) < 768,
                "sql_log_invalid", f"index {idx} cannot fit the RLE1 descriptor")
        require(type(row.get("committed")) is bool and
                row["committed"] == (idx <= hardstate["commit"]),
                "sql_commit_mismatch", f"index {idx} SQL committed flag differs from hardstate")
        if op == "OP_PARWAL":
            plsn = validate_parwal(payload, row.get("parwal"), idx)
            require(plsn not in parwal_plsns, "parwal_duplicate",
                    f"ParWAL sequence {plsn} appears in multiple Raft entries")
            parwal_plsns.add(plsn)
            flush = integer(evidence.get("partition_flush_lsn"), "parwal_flush_unknown")
            require(plsn <= flush, "parwal_not_flushed",
                    f"ParWAL sequence {plsn} exceeds reported flushed sequence {flush}")
        else:
            require(row.get("parwal") is None, "sql_log_invalid",
                    f"non-ParWAL index {idx} unexpectedly carries ParWAL bytes")
        fingerprint = hashlib.sha256(json.dumps(
            [idx, term, op, payload, row.get("parwal")], sort_keys=True,
            separators=(",", ":"), ensure_ascii=False).encode("utf-8")).hexdigest()
        entries.append((idx, fingerprint))
        expected += 1
        previous_term = term
    last = expected - 1
    require(hardstate["commit"] <= last, "committed_log_missing",
            f"hardstate commit {hardstate['commit']} exceeds last visible SQL row {last}")
    if hardstate["base"]:
        snap = evidence.get("snapshot")
        require(group_id == 0 and type(snap) is dict and
                snap.get("index") == hardstate["base"] and
                snap.get("term") == hardstate["base_term"] and
                type(snap.get("node_map")) is list and
                type(snap.get("partition_map")) is list,
                "snapshot_unverified", "compacted base lacks matching control snapshot")
    return dict(sql_sha256=hashlib.sha256(raw).hexdigest(), last=last,
                parwal_records=len(parwal_plsns), entries=entries,
                configured_members=evidence.get("members"))


def audit_node(node_id, pgdata, sql_path, group_id, controldata):
    sid = controlled_pgdata(pgdata, controldata)
    journal = pgdata / f"pg_raft_durable_log.{group_id}"
    manifest = pgdata / f".raft-group-{group_id:016x}.lock"
    require(not os.path.lexists(journal) and not os.path.lexists(manifest),
            "journal_or_manifest_present",
            "group already has RDL/manifest evidence; use normal journal recovery, never overwrite it")
    uuid, voters, identity_hash = inspect_identity(pgdata, sid, node_id)
    count = inspect_history(pgdata, sid, node_id, group_id)
    marker_hash = inspect_marker(pgdata, sid, group_id)
    hs = inspect_hardstate(pgdata, group_id)
    sql = inspect_sql(sql_path, group_id, sid, node_id, hs)
    return dict(node_id=node_id, pgdata=str(pgdata), system_identifier=sid,
                cluster_uuid=uuid.hex(), bootstrap_voters=voters,
                identity_sha256=identity_hash, seen_marker_sha256=marker_hash,
                history_groups=count, hardstate=hs, sql=sql)


def compare_nodes(nodes, group_id):
    if not nodes:
        return
    identity = (nodes[0]["cluster_uuid"], nodes[0]["bootstrap_voters"])
    seen_ids = set()
    seen_system_ids = set()
    for node in nodes:
        require(node["node_id"] not in seen_ids, "duplicate_node",
                f"node {node['node_id']} supplied twice")
        seen_ids.add(node["node_id"])
        require(node["system_identifier"] not in seen_system_ids,
                "duplicate_pgdata", "two node exports have the same PostgreSQL system identifier")
        seen_system_ids.add(node["system_identifier"])
        require((node["cluster_uuid"], node["bootstrap_voters"]) == identity,
                "cross_node_identity_mismatch", "cluster UUID or genesis voters differ")
    supplied_bootstrap = sorted(seen_ids.intersection(identity[1]))
    common = min(n["sql"]["last"] for n in nodes)
    base = max(n["hardstate"]["base"] for n in nodes)
    by_index = {}
    for node in nodes:
        for idx, digest in node["sql"]["entries"]:
            if idx > common or idx <= base:
                continue
            old = by_index.setdefault(idx, digest)
            require(old == digest, "cross_node_log_conflict",
                    f"visible Raft descriptor/ParWAL bytes differ at index {idx}")
    # Matching exported rows is only a consistency observation; the old SQL
    # projection cannot certify an acknowledged suffix or a config quorum.
    return dict(group_id=group_id, compared_from=base + 1,
                compared_to=common, matching_visible_entries=len(by_index),
                supplied_nodes=sorted(seen_ids),
                supplied_bootstrap_voters=supplied_bootstrap,
                warning="bootstrap voters are not proof of the current committed configuration")


def capture_sql(args):
    gid = integer(args.group_id, "group_invalid", 0)
    integer(args.timeout, "timeout_invalid", 1, 3600)
    query = f"""
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
WITH local AS (
  SELECT CASE WHEN {gid} = 0 THEN NULL::oid
              ELSE partdist.local_partition_for_shard({gid}::bigint) END AS loid
), rows AS (
  SELECT l.log_index, l.term, l.op_type, l.payload, l.committed,
         CASE WHEN l.op_type = 'OP_PARWAL' AND r.orig_lsn IS NOT NULL
              THEN jsonb_build_object('partition_lsn', (l.payload->>'partition_lsn')::bigint,
                    'orig_lsn', r.orig_lsn::text, 'rmid', r.rmid, 'info', r.info,
                    'flags', r.flags, 'gxid', r.gxid, 'data_hex', encode(r.data,'hex'))
              ELSE NULL END AS parwal
    FROM partdist.raft_log l CROSS JOIN local
    LEFT JOIN LATERAL partdist.partwal_read_record(
      local.loid, CASE WHEN l.op_type='OP_PARWAL'
                       THEN (l.payload->>'partition_lsn')::bigint ELSE NULL END) r
      ON l.op_type='OP_PARWAL'
   WHERE l.group_id={gid}
)
SELECT jsonb_build_object(
  'format', '{FORMAT}', 'group_id', {gid},
  'system_identifier', (SELECT system_identifier FROM pg_control_system()),
  'node_id', (SELECT groupid FROM pg_dist_local_group),
  'raft_enabled', current_setting('pg_raft.raft_enabled', true),
  'prepared_count', (SELECT count(*) FROM pg_prepared_xacts),
  'dtx_pending_count', partdist.dtx_pending_count(),
  'members', (SELECT members FROM partdist.raft_group WHERE group_id={gid}),
  'partition_flush_lsn', CASE WHEN {gid}=0 THEN NULL ELSE
       (SELECT partdist.get_partition_flush_lsn(loid) FROM local) END,
  'raft_log', COALESCE((SELECT jsonb_agg(jsonb_build_object(
        'index',log_index,'term',term,'op',op_type,'payload',payload,
        'committed',committed,'parwal',parwal) ORDER BY log_index) FROM rows),
        '[]'::jsonb),
  'snapshot', CASE WHEN {gid}=0 THEN (SELECT jsonb_build_object(
       'index',last_included_index,'term',last_included_term,
       'node_map',node_map,'partition_map',partition_map)
       FROM partdist.raft_snapshot WHERE singleton=1) ELSE NULL END
)::text;
COMMIT;
"""
    cmd = [str(args.psql), "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1"]
    if args.conninfo:
        cmd.extend(["--dbname", args.conninfo])
    cmd.extend(["--command", query])
    try:
        run = subprocess.run(cmd, text=True, stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE, timeout=args.timeout, check=False)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise AuditError("sql_capture_failed", str(exc)) from exc
    require(run.returncode == 0, "sql_capture_failed", run.stderr.strip())
    lines = [line for line in run.stdout.splitlines() if line.strip()]
    require(len(lines) == 1, "sql_capture_invalid",
            f"expected one JSON result, got {len(lines)} nonempty lines")
    try:
        doc = json.loads(lines[0])
    except json.JSONDecodeError as exc:
        raise AuditError("sql_capture_invalid", str(exc)) from exc
    require(type(doc) is dict and doc.get("format") == FORMAT and
            doc.get("raft_enabled") == "off", "raft_not_disabled",
            "SQL source must explicitly run pg_raft.raft_enabled=off")
    require(doc.get("group_id") == gid and
            type(doc.get("system_identifier")) is int and
            type(doc.get("node_id")) is int,
            "sql_capture_invalid", "SQL export omitted group or PostgreSQL node identity")
    out = args.output.absolute()
    refuse_pgdata_output(out)
    raw = (json.dumps(doc, sort_keys=True, separators=(",", ":")) + "\n").encode()
    require(len(raw) <= MAX_SQL_BYTES, "sql_capture_invalid", "SQL evidence exceeds size limit")
    fd = os.open(out, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        with os.fdopen(fd, "wb", closefd=False) as f:
            f.write(raw)
            f.flush()
            os.fsync(f.fileno())
    finally:
        os.close(fd)
    dirfd = os.open(out.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(dirfd)
    finally:
        os.close(dirfd)
    print(json.dumps(dict(status="captured", output=str(out),
                          sha256=hashlib.sha256(raw).hexdigest(),
                          warning="SQL evidence is a transactional projection, not a quorum certificate"),
                     ensure_ascii=False))


def audit(args):
    group_id = integer(args.group_id, "group_invalid", 0)
    report = dict(format="pg-raft-legacy-audit-report-v1", group_id=group_id,
                  status="refused", nodes=[], errors=[],
                  missing_proofs=[
                      "independent_original_acknowledged_log_history",
                      "committed_genesis_and_configuration_chain",
                      "snapshot_or_physical_baseline_provenance",
                  ],
                  explanation="Transactional SQL rows and local hardstate cannot prove the original quorum-acknowledged log and committed membership. No RDL was created.")
    for text_id, data, sql in args.node:
        try:
            node_id = integer(int(text_id), "node_id_invalid", 1, 65534)
            item = audit_node(node_id, Path(data).absolute(), Path(sql).absolute(),
                              group_id, args.pg_controldata)
            report["nodes"].append(item)
        except (AuditError, OSError, ValueError) as exc:
            code = exc.code if isinstance(exc, AuditError) else "audit_io_error"
            report["errors"].append(dict(node=text_id, code=code, detail=str(exc)))
    if not report["errors"]:
        try:
            report["visible_prefix"] = compare_nodes(report["nodes"], group_id)
        except AuditError as exc:
            report["errors"].append(dict(code=exc.code, detail=exc.detail))
    if any(e["code"] in ("identity_missing", "identity_invalid", "identity_mismatch")
           for e in report["errors"]):
        report["missing_proofs"].append("controlled_legacy_cluster_identity_enrollment")
    if report["nodes"]:
        # Do not duplicate raw SQL contents or all per-entry hashes in a report.
        for node in report["nodes"]:
            node["sql"].pop("entries")
    output = json.dumps(report, indent=2, sort_keys=True, ensure_ascii=False)
    if args.report:
        out = args.report.absolute()
        refuse_pgdata_output(out)
        for _, data, _ in args.node:
            require(not out.resolve().is_relative_to(Path(data).absolute().resolve()),
                    "report_inside_pgdata", "audit report must be outside every source PGDATA")
        fd = os.open(out, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        try:
            with os.fdopen(fd, "w", closefd=False, encoding="utf-8") as f:
                f.write(output + "\n")
                f.flush()
                os.fsync(f.fileno())
        finally:
            os.close(fd)
        dirfd = os.open(out.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(dirfd)
        finally:
            os.close(dirfd)
    print(output)
    return 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    capture = sub.add_parser("capture-sql", help="export from an isolated read-only clone with Raft disabled")
    capture.add_argument("--group-id", type=int, required=True)
    capture.add_argument("--psql", type=Path, default=Path("psql"))
    capture.add_argument("--conninfo", default=None)
    capture.add_argument("--timeout", type=int, default=120)
    capture.add_argument("--output", type=Path, required=True)
    check = sub.add_parser("audit", help="inspect stopped node copies and SQL exports; always fail closed")
    check.add_argument("--group-id", type=int, required=True)
    check.add_argument("--node", nargs=3, action="append", required=True,
                       metavar=("NODE_ID", "STOPPED_PGDATA", "SQL_EXPORT"))
    check.add_argument("--pg-controldata", type=Path, default=Path("pg_controldata"))
    check.add_argument("--report", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.command == "capture-sql":
            capture_sql(args)
            return 0
        return audit(args)
    except (AuditError, OSError) as exc:
        code = exc.code if isinstance(exc, AuditError) else "audit_io_error"
        print(json.dumps(dict(status="refused", code=code, detail=str(exc)),
                         ensure_ascii=False), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
