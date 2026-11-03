#!/usr/bin/env python3
"""Offline prototype tests; these do not certify Raft or ledger authorization."""
import importlib.util
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import unittest
import uuid
from unittest import mock


TOOL = Path(__file__).resolve().parents[1] / 'tools' / 'raft_node_ledger.py'
SPEC = importlib.util.spec_from_file_location('raft_node_ledger', TOOL)
ledger = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ledger)


class OfflineLedgerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='raft-ledger-unit-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.pgdata = self.root / 'pgdata'
        self.pgdata.mkdir(mode=0o700)
        self.ctrldata = self.root / 'pg_controldata'
        self.ctrldata.write_text('#!/bin/sh\nprintf "Database system identifier: 123456789\\n"\n')
        self.ctrldata.chmod(0o700)
        self.incarnation = uuid.uuid4()
        self.cluster = uuid.uuid4()
        self.generation = uuid.uuid4()
        self.identity = {'system_identifier': 123456789, 'node_id': 2,
                         'node_incarnation': str(self.incarnation),
                         'cluster_id': str(self.cluster)}
        header = ledger.HEADER_BODY.pack(ledger.MAGIC, ledger.VERSION, 123456789, 2,
                                         self.incarnation.bytes, self.cluster.bytes)
        checksum = ledger.digest(header)
        ledger.create_file(self.pgdata / ledger.LOCK, b'')
        ledger.create_file(self.pgdata / ledger.LEDGER, header + checksum)
        ledger.create_file(self.pgdata / ledger.ANCHOR,
                           ledger.encode_anchor(123456789, 2, self.incarnation.bytes,
                                                self.cluster.bytes, 0, checksum))
        manifest = self.manifest(0)
        ledger.provision(self.pgdata, self.ctrldata, manifest,
                         creating_fresh_control_group=True)

    def manifest(self, gid):
        return {**self.identity, 'group_id': gid,
                'group_generation': str(self.generation), 'voters': [3, 2, 1]}

    def read(self):
        return ledger.read_ledger(self.pgdata, 123456789)

    def test_new_group_once_and_identity_checks(self):
        ledger.provision(self.pgdata, self.ctrldata, self.manifest(51))
        before = (self.pgdata / ledger.LEDGER).read_bytes()
        with self.assertRaisesRegex(ledger.LedgerError, 'already seen'):
            ledger.provision(self.pgdata, self.ctrldata, self.manifest(51))
        with self.assertRaisesRegex(ledger.LedgerError, 'node_id'):
            ledger.provision(self.pgdata, self.ctrldata, {**self.manifest(52), 'node_id': 9})
        self.assertEqual(before, (self.pgdata / ledger.LEDGER).read_bytes())
        _, groups, _ = self.read()
        self.assertEqual(groups[51]['voters'], [1, 2, 3])
        ledger.verify_hardstates(self.pgdata, groups)

    def test_any_truncation_and_corrupt_bytes_fail_closed(self):
        for name in (ledger.LEDGER, ledger.ANCHOR):
            path = self.pgdata / name
            original = path.read_bytes()
            for length in range(len(original)):
                path.write_bytes(original[:length])
                with self.subTest(name=name, length=length):
                    with self.assertRaises((ledger.LedgerError, OSError, struct.error)):
                        self.read()
            path.write_bytes(original)
            for position in (0, len(original) // 2, len(original) - 1):
                changed = bytearray(original)
                changed[position] ^= 1
                path.write_bytes(changed)
                with self.subTest(name=name, position=position):
                    with self.assertRaises((ledger.LedgerError, OSError, struct.error)):
                        self.read()
            path.write_bytes(original)
        self.assertIn(0, self.read()[1])

    def test_missing_ledger_anchor_and_bad_system_identifier_refused(self):
        for name in (ledger.LEDGER, ledger.ANCHOR):
            path = self.pgdata / name
            backup = path.read_bytes()
            path.unlink()
            with self.assertRaises(OSError):
                self.read()
            path.write_bytes(backup)
        with self.assertRaisesRegex(ledger.LedgerError, 'identity'):
            ledger.read_ledger(self.pgdata, 123456790)

    def test_failed_anchor_write_does_not_initialize_or_allow_retry(self):
        original_create = ledger.create_file
        def inject(path, data):
            if path.name == ledger.ANCHOR + '.next':
                raise OSError('injected crash before anchor update')
            return original_create(path, data)
        with mock.patch.object(ledger, 'create_file', side_effect=inject):
            with self.assertRaisesRegex(OSError, 'injected'):
                ledger.provision(self.pgdata, self.ctrldata, self.manifest(61))
        self.assertFalse(ledger.hardstate_path(self.pgdata, 61).exists())
        with self.assertRaisesRegex(ledger.LedgerError, 'length differs'):
            ledger.provision(self.pgdata, self.ctrldata, self.manifest(61))

    def test_missing_hardstate_after_record_must_not_be_reinitialized(self):
        original_create = ledger.create_file
        def inject(path, data):
            if path == ledger.hardstate_path(self.pgdata, 62):
                raise OSError('injected crash after anchored record')
            return original_create(path, data)
        with mock.patch.object(ledger, 'create_file', side_effect=inject):
            with self.assertRaisesRegex(OSError, 'injected'):
                ledger.provision(self.pgdata, self.ctrldata, self.manifest(62))
        with self.assertRaises((ledger.LedgerError, OSError)):
            ledger.provision(self.pgdata, self.ctrldata, self.manifest(62))
        self.assertFalse(ledger.hardstate_path(self.pgdata, 62).exists())
        with self.assertRaises((ledger.LedgerError, OSError)):
            ledger.verify_hardstates(self.pgdata, self.read()[1])

    def test_write_all_handles_short_writes(self):
        path = self.root / 'short-write'
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        original_write = os.write
        calls = []
        def short_write(outfd, value):
            calls.append(len(value))
            return original_write(outfd, value[:7])
        try:
            with mock.patch.object(ledger.os, 'write', side_effect=short_write):
                ledger.write_all(fd, bytes(range(100)))
        finally:
            os.close(fd)
        self.assertGreater(len(calls), 1)
        self.assertEqual(path.read_bytes(), bytes(range(100)))

    def test_fsync_failure_before_anchor_never_becomes_new_group(self):
        with mock.patch.object(ledger.os, 'fsync', side_effect=OSError('injected fsync failure')):
            with self.assertRaisesRegex(OSError, 'injected'):
                ledger.provision(self.pgdata, self.ctrldata, self.manifest(63))
        self.assertFalse(ledger.hardstate_path(self.pgdata, 63).exists())
        with self.assertRaisesRegex(ledger.LedgerError, 'length differs'):
            ledger.provision(self.pgdata, self.ctrldata, self.manifest(63))

    def test_rename_failure_leaves_anchor_mismatch_and_is_not_retried(self):
        with mock.patch.object(ledger.os, 'replace', side_effect=OSError('injected rename failure')):
            with self.assertRaisesRegex(OSError, 'injected'):
                ledger.provision(self.pgdata, self.ctrldata, self.manifest(64))
        self.assertTrue((self.pgdata / (ledger.ANCHOR + '.next')).exists())
        with self.assertRaises(ledger.LedgerError):
            ledger.provision(self.pgdata, self.ctrldata, self.manifest(64))

    def test_directory_fsync_failure_after_anchor_keeps_group_seen(self):
        with mock.patch.object(ledger, 'sync_dir', side_effect=OSError('injected directory fsync failure')):
            with self.assertRaisesRegex(OSError, 'injected'):
                ledger.provision(self.pgdata, self.ctrldata, self.manifest(65))
        self.assertFalse(ledger.hardstate_path(self.pgdata, 65).exists())
        self.assertIn(65, self.read()[1])
        with self.assertRaises((ledger.LedgerError, OSError)):
            ledger.provision(self.pgdata, self.ctrldata, self.manifest(65))

    def test_directory_fsync_failure_after_hardstate_never_reinitializes(self):
        original_sync = ledger.sync_dir
        calls = 0
        def fail_second(path):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise OSError('injected final directory fsync failure')
            return original_sync(path)
        with mock.patch.object(ledger, 'sync_dir', side_effect=fail_second):
            with self.assertRaisesRegex(OSError, 'injected'):
                ledger.provision(self.pgdata, self.ctrldata, self.manifest(66))
        before = ledger.hardstate_path(self.pgdata, 66).read_bytes()
        # Static validation cannot establish durability after fsync failed.
        # It may succeed here and must never be used as a startup gate.
        ledger.verify_hardstates(self.pgdata, self.read()[1])
        with self.assertRaisesRegex(ledger.LedgerError, 'already seen'):
            ledger.provision(self.pgdata, self.ctrldata, self.manifest(66))
        self.assertEqual(before, ledger.hardstate_path(self.pgdata, 66).read_bytes())

    def test_concurrent_same_group_only_one_can_initialize(self):
        manifest = self.root / 'manifest.json'
        manifest.write_text(json.dumps(self.manifest(71)))
        cmd = [sys.executable, str(TOOL), 'provision-group', '--pgdata', str(self.pgdata),
               '--pg-controldata', str(self.ctrldata), '--manifest', str(manifest)]
        children = [subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                    for _ in range(2)]
        results = [(p.wait(timeout=30), *p.communicate()) for p in children]
        self.assertEqual(sorted(result[0] for result in results), [0, 1], results)
        self.assertEqual(set(self.read()[1]), {0, 71})
        ledger.verify_hardstates(self.pgdata, self.read()[1])

    def test_existing_directory_and_pidfile_refused_without_changes(self):
        args = mock.Mock(pgdata=str(self.pgdata), node_id=2,
                         cluster_id=str(self.cluster), group0_generation=str(self.generation),
                         voters='1,2,3', pg_bin=str(self.root))
        with mock.patch.object(ledger.subprocess, 'run') as runner:
            with self.assertRaisesRegex(ledger.LedgerError, 'already exists'):
                ledger.bootstrap_new(args)
            runner.assert_not_called()
        (self.pgdata / 'postmaster.pid').write_text('123')
        with self.assertRaisesRegex(ledger.LedgerError, 'postmaster.pid'):
            ledger.provision(self.pgdata, self.ctrldata, self.manifest(81))

    def test_new_pgdata_parent_fsync_failure_stops_before_initdb(self):
        fresh = self.root / 'fresh-but-parent-sync-fails'
        args = mock.Mock(pgdata=str(fresh), node_id=2,
                         cluster_id=str(self.cluster), group0_generation=str(self.generation),
                         voters='1,2,3', pg_bin=str(self.root))
        with mock.patch.object(ledger.os, 'fsync', side_effect=OSError('injected parent fsync')):
            with mock.patch.object(ledger.subprocess, 'run') as runner:
                with self.assertRaisesRegex(OSError, 'injected parent fsync'):
                    ledger.bootstrap_new(args)
                runner.assert_not_called()
        self.assertTrue(fresh.is_dir())
        self.assertFalse((fresh / ledger.LEDGER).exists())
        with self.assertRaisesRegex(ledger.LedgerError, 'already exists'):
            ledger.bootstrap_new(args)

    def test_directory_replacement_during_initdb_is_refused(self):
        fresh = self.root / 'fresh-race'
        displaced = self.root / 'displaced'
        args = mock.Mock(pgdata=str(fresh), node_id=2,
                         cluster_id=str(self.cluster), group0_generation=str(self.generation),
                         voters='1,2,3', pg_bin=str(self.root))
        def replace_directory(*unused_args, **unused_kwargs):
            fresh.rename(displaced)
            fresh.mkdir()
            return mock.Mock(returncode=0)
        with mock.patch.object(ledger.subprocess, 'run', side_effect=replace_directory):
            with self.assertRaisesRegex(ledger.LedgerError, 'changed during initdb'):
                ledger.bootstrap_new(args)
        self.assertFalse((fresh / ledger.LEDGER).exists())

    def test_complete_joint_rollback_is_not_detectable_without_external_anchor(self):
        # Known fundamental limitation: a full coherent rollback of both files
        # passes their local checks. This documents a threat, not safety.
        old_ledger = (self.pgdata / ledger.LEDGER).read_bytes()
        old_anchor = (self.pgdata / ledger.ANCHOR).read_bytes()
        ledger.provision(self.pgdata, self.ctrldata, self.manifest(91))
        (self.pgdata / ledger.LEDGER).write_bytes(old_ledger)
        (self.pgdata / ledger.ANCHOR).write_bytes(old_anchor)
        self.assertNotIn(91, self.read()[1])
        # Existing hardstate independently prevents this specific re-provision;
        # a coherent rollback that also removes it cannot be detected locally.
        with self.assertRaisesRegex(ledger.LedgerError, 'already exists'):
            ledger.provision(self.pgdata, self.ctrldata, self.manifest(91))

    def test_single_hardstate_rollback_is_not_detectable_by_ledger(self):
        # Ledger records group birth only; it does not anchor later term/vote.
        # A valid older file therefore passes static checking. Known limitation.
        ledger.provision(self.pgdata, self.ctrldata, self.manifest(92))
        path = ledger.hardstate_path(self.pgdata, 92)
        old = path.read_bytes()
        path.write_bytes(ledger.HARDSTATE.pack(ledger.HS_MAGIC, ledger.HS_VERSION,
                                               100, 2, 0, 0, 0, 0))
        ledger.verify_hardstates(self.pgdata, self.read()[1])
        path.write_bytes(old)
        ledger.verify_hardstates(self.pgdata, self.read()[1])
        self.assertEqual(ledger.HARDSTATE.unpack(path.read_bytes())[2:4], (0, 0))


if __name__ == '__main__':
    unittest.main(verbosity=2)
