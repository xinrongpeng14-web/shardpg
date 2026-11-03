#!/usr/bin/env python3
"""Validate the immutable per-node certificate for one shared cluster UUID."""
import ctypes
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
UUID = b'51f02f06-5dad-4aa5-91ec-280ff6499f33'
FILE = 'pg_raft_cluster_identity'


class ClusterIdentityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cc = shutil.which(os.environ.get('CC', 'cc'))
        if not cc:
            raise unittest.SkipTest('C compiler unavailable')
        cls.build = tempfile.TemporaryDirectory(prefix='raft-cluster-id-build-')
        output = Path(cls.build.name) / 'identity.so'
        proc = subprocess.run([cc, '-std=c11', '-Wall', '-Wextra', '-Werror',
                               '-shared', '-fPIC', '-I', str(ROOT / 'include'),
                               str(ROOT / 'src/raft_cluster_identity.c'), '-o', str(output)],
                              text=True, capture_output=True, timeout=30)
        if proc.returncode:
            raise AssertionError(proc.stderr)
        cls.lib = ctypes.CDLL(str(output), use_errno=True)
        cls.lib.rci_parse_uuid.argtypes = [ctypes.c_char_p, ctypes.c_void_p]
        cls.lib.rci_parse_uuid.restype = ctypes.c_int
        cls.lib.rci_format_uuid.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
        cls.lib.rci_parse_voters.argtypes = [ctypes.c_char_p, ctypes.c_void_p,
                                              ctypes.c_void_p]
        cls.lib.rci_parse_voters.restype = ctypes.c_int
        cls.lib.rci_create.argtypes = [ctypes.c_char_p, ctypes.c_uint64,
                                       ctypes.c_uint32, ctypes.c_void_p,
                                       ctypes.c_void_p, ctypes.c_uint32]
        cls.lib.rci_create.restype = ctypes.c_int
        cls.lib.rci_read.argtypes = [ctypes.c_char_p, ctypes.c_uint64,
                                     ctypes.c_uint32, ctypes.c_void_p,
                                     ctypes.c_void_p, ctypes.c_void_p]
        cls.lib.rci_read.restype = ctypes.c_int
        cls.lib.rci_read_nosync.argtypes = cls.lib.rci_read.argtypes
        cls.lib.rci_read_nosync.restype = ctypes.c_int
        cls.lib.rci_restore_from_backup.argtypes = [ctypes.c_char_p, ctypes.c_char_p,
                                                     ctypes.c_uint64, ctypes.c_uint32,
                                                     ctypes.c_void_p, ctypes.c_void_p,
                                                     ctypes.c_uint32]
        cls.lib.rci_restore_from_backup.restype = ctypes.c_int

    @classmethod
    def tearDownClass(cls):
        cls.build.cleanup()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='raft-cluster-id-case-')
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)
        self.raw = (ctypes.c_ubyte * 16)()
        self.voters = (ctypes.c_uint32 * 64)(1, 2, 3)
        self.result_voters = (ctypes.c_uint32 * 64)()
        self.n_voters = ctypes.c_uint32()
        self.assertEqual(self.lib.rci_parse_uuid(UUID, self.raw), 0)

    def test_parse_and_format(self):
        output = ctypes.create_string_buffer(37)
        self.lib.rci_format_uuid(self.raw, output)
        self.assertEqual(output.value, UUID)
        for invalid in (b'', b'0' * 36, b'51f02f065dad4aa591ec280ff6499f33',
                        b'51f02f06-5dad-4aa5-91ec-280ff6499f3g'):
            self.assertEqual(self.lib.rci_parse_uuid(invalid, self.raw), -1)
        self.assertEqual(self.lib.rci_parse_voters(b'1,2,3', self.result_voters,
                                                   ctypes.byref(self.n_voters)), 0)
        self.assertEqual(self.n_voters.value, 3)
        self.assertEqual(list(self.result_voters)[:3], [1, 2, 3])
        for invalid in (b'', b'3,2', b'1,1', b'0,1', b'65535', b'1, 2',
                        b','.join(str(i).encode() for i in range(1, 34))):
            self.assertEqual(self.lib.rci_parse_voters(invalid, self.result_voters,
                                                       ctypes.byref(self.n_voters)), -1)

    def test_create_read_refuse_recreate_foreign_and_damage(self):
        path = os.fsencode(self.path)
        result = (ctypes.c_ubyte * 16)()
        self.assertEqual(self.lib.rci_create(path, 12345, 47, self.raw,
                                              self.voters, 3), 0)
        self.assertEqual(self.lib.rci_read(path, 12345, 47, result,
                                            self.result_voters,
                                            ctypes.byref(self.n_voters)), 0)
        self.assertEqual(bytes(result), bytes(self.raw))
        self.assertEqual(self.lib.rci_read_nosync(path, 12345, 47, result,
                                                   self.result_voters,
                                                   ctypes.byref(self.n_voters)), 0)
        self.assertEqual(list(self.result_voters)[:self.n_voters.value], [1, 2, 3])
        self.assertEqual(self.lib.rci_create(path, 12345, 47, self.raw,
                                              self.voters, 3), -1)
        self.assertEqual(self.lib.rci_read(path, 12345, 48, result,
                                            self.result_voters,
                                            ctypes.byref(self.n_voters)), -1)
        self.assertEqual(self.lib.rci_read(path, 12346, 47, result,
                                            self.result_voters,
                                            ctypes.byref(self.n_voters)), -1)
        original = (self.path / FILE).read_bytes()
        self.assertEqual(len(original), 304)
        corrupted = bytearray(original)
        corrupted[24] ^= 1
        (self.path / FILE).write_bytes(corrupted)
        self.assertEqual(self.lib.rci_read_nosync(path, 12345, 47, result,
                                                   self.result_voters,
                                                   ctypes.byref(self.n_voters)), -1)
        self.assertEqual(self.lib.rci_read(path, 12345, 47, result,
                                            self.result_voters,
                                            ctypes.byref(self.n_voters)), -1)
        (self.path / FILE).write_bytes(original)
        self.assertEqual(self.lib.rci_read(path, 12345, 47, result,
                                            self.result_voters,
                                            ctypes.byref(self.n_voters)), 0)
        (self.path / FILE).unlink()
        self.assertEqual(self.lib.rci_read(path, 12345, 47, result,
                                            self.result_voters,
                                            ctypes.byref(self.n_voters)), -1)
        self.assertFalse((self.path / FILE).exists())

    def test_rejects_symlink_and_zero_uuid(self):
        path = os.fsencode(self.path)
        zero = (ctypes.c_ubyte * 16)()
        self.assertEqual(self.lib.rci_create(path, 12345, 47, zero,
                                              self.voters, 3), -1)
        self.assertEqual(list(self.path.iterdir()), [])
        (self.path / FILE).symlink_to(self.path / 'missing')
        self.assertEqual(self.lib.rci_read(path, 12345, 47, self.raw,
                                            self.result_voters,
                                            ctypes.byref(self.n_voters)), -1)

    def test_offline_restore_requires_matching_backup_and_stopped_target(self):
        with tempfile.TemporaryDirectory(prefix='raft-cluster-backup-') as outer:
            backup = Path(outer) / 'backup'
            target = Path(outer) / 'target'
            backup.mkdir()
            target.mkdir()
            self.assertEqual(self.lib.rci_create(os.fsencode(backup), 12345, 47,
                                                  self.raw, self.voters, 3), 0)
            restore = lambda: self.lib.rci_restore_from_backup(
                os.fsencode(target), os.fsencode(backup), 12345, 47,
                self.raw, self.voters, 3)
            self.assertEqual(restore(), 0)
            self.assertEqual((target / FILE).read_bytes(), (backup / FILE).read_bytes())
            self.assertEqual(restore(), -1, 'valid existing identity is never replaced')
            (target / FILE).write_bytes(b'corrupt identity')
            self.assertEqual(restore(), 0)
            evidence = list(target.glob('pg_raft_cluster_identity.damaged.*'))
            self.assertEqual(len(evidence), 1)
            self.assertEqual(evidence[0].read_bytes(), b'corrupt identity')
            (target / FILE).unlink()
            (target / 'postmaster.pid').write_text('running')
            self.assertEqual(restore(), -1)
            self.assertFalse((target / FILE).exists())
            (target / 'postmaster.pid').unlink()
            wrong_voters = (ctypes.c_uint32 * 64)(1, 3)
            self.assertEqual(self.lib.rci_restore_from_backup(
                os.fsencode(target), os.fsencode(backup), 12345, 47,
                self.raw, wrong_voters, 2), -1)
            self.assertFalse((target / FILE).exists())

    def test_offline_restore_refuses_valid_foreign_certificate(self):
        with tempfile.TemporaryDirectory(prefix='raft-cluster-foreign-') as outer:
            backup = Path(outer) / 'backup'
            target = Path(outer) / 'target'
            backup.mkdir()
            target.mkdir()
            self.assertEqual(self.lib.rci_create(os.fsencode(backup), 12345, 47,
                                                  self.raw, self.voters, 3), 0)
            self.assertEqual(self.lib.rci_create(os.fsencode(target), 12346, 48,
                                                  self.raw, self.voters, 3), 0)
            original = (target / FILE).read_bytes()
            self.assertEqual(self.lib.rci_restore_from_backup(
                os.fsencode(target), os.fsencode(backup), 12345, 47,
                self.raw, self.voters, 3), -1)
            self.assertEqual((target / FILE).read_bytes(), original)
            self.assertEqual(list(target.iterdir()), [target / FILE])


if __name__ == '__main__':
    unittest.main(verbosity=2)
