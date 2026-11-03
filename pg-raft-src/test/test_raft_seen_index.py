#!/usr/bin/env python3
"""Exercise the standalone seen index. This is not a Raft integration test."""
import ctypes
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / 'src/raft_seen_index.c'
INC = ROOT / 'include'
DATA = 'pg_raft_seen_index.experimental'
ANCHOR = 'pg_raft_seen_anchor.experimental'
LOCK = 'pg_raft_seen_index.lock.experimental'
NEXT = 'pg_raft_seen_anchor.next.experimental'

# Linker wrappers provide deterministic I/O faults in this standalone test.
SHIM = r'''
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stddef.h>
#include <sys/types.h>
#include <unistd.h>
static int fault, calls;
void inject(int f) { fault=f; calls=0; }
int __real_fsync(int);
ssize_t __real_pwrite(int,const void *,size_t,off_t);
int __wrap_fsync(int fd) {
  calls++;
  if (fault==calls) { errno=EIO; return -1; }
  /* Inject an interrupted-anchor remnant after the preliminary check but
   * before the locked recheck (300), or just before create publishes (301). */
  if ((fault==300 && calls==2) || (fault==301 && calls==5)) {
    int p=openat(fd,"pg_raft_seen_anchor.next.experimental",O_WRONLY|O_CREAT|O_EXCL,0600);
    if (p<0) return -1;
    if (close(p)<0) return -1;
  }
  return __real_fsync(fd);
}
ssize_t __wrap_pwrite(int fd,const void *p,size_t n,off_t o) {
  if (fault==100) { fault=101; return __real_pwrite(fd,p,n/2,o); }
  if (fault==101) { fault=0; errno=EIO; return -1; }
  if (fault==200 && n>1) return __real_pwrite(fd,p,n/2,o);
  return __real_pwrite(fd,p,n,o);
}
'''


class SeenIndexTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cc = shutil.which(os.environ.get('CC', 'cc'))
        if not cc:
            raise unittest.SkipTest('C compiler unavailable')
        cls.tmp = tempfile.TemporaryDirectory(prefix='raft-seen-index-build-')
        shim, output = Path(cls.tmp.name) / 'shim.c', Path(cls.tmp.name) / 'seen.so'
        shim.write_text(SHIM)
        build = subprocess.run([cc, '-std=c11', '-Wall', '-Wextra', '-Werror',
                                '-shared', '-fPIC', '-I', str(INC), str(SRC), str(shim),
                                '-Wl,--wrap=fsync', '-Wl,--wrap=pwrite', '-o', str(output)],
                               text=True, capture_output=True, timeout=45)
        if build.returncode:
            raise AssertionError(build.stdout + build.stderr)
        cls.lib = ctypes.CDLL(str(output), use_errno=True)
        cls.node = (ctypes.c_ubyte * 16)(*range(1, 17))
        cls.lib.rsi_create.argtypes = [ctypes.c_char_p, ctypes.c_uint64, ctypes.c_void_p]
        cls.lib.rsi_create.restype = ctypes.c_void_p
        cls.lib.rsi_open.argtypes = [ctypes.c_char_p, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_uint64]
        cls.lib.rsi_open.restype = ctypes.c_void_p
        cls.lib.rsi_record.argtypes = [ctypes.c_void_p, ctypes.c_uint64]
        cls.lib.rsi_record.restype = ctypes.c_int
        cls.lib.rsi_contains.argtypes = [ctypes.c_void_p, ctypes.c_uint64]
        cls.lib.rsi_contains.restype = ctypes.c_int
        cls.lib.rsi_count.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint64)]
        cls.lib.rsi_count.restype = ctypes.c_int
        cls.lib.rsi_close.argtypes = [ctypes.c_void_p]
        cls.lib.rsi_restore_one_component.argtypes = [ctypes.c_char_p, ctypes.c_char_p,
                                                        ctypes.c_uint64, ctypes.c_void_p]
        cls.lib.rsi_restore_one_component.restype = ctypes.c_int
        cls.lib.inject.argtypes = [ctypes.c_int]

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory(prefix='raft-seen-index-case-')
        self.path = Path(self.tmpdir.name)
        self.p = os.fsencode(self.path)
        self.lib.inject(0)

    def tearDown(self):
        self.lib.inject(0)
        self.tmpdir.cleanup()

    def create(self):
        x = self.lib.rsi_create(self.p, 123456, self.node)
        self.assertTrue(x, f'create errno={ctypes.get_errno()}')
        return x

    def reopen(self, floor=0):
        return self.lib.rsi_open(self.p, 123456, self.node, floor)

    def test_record_survives_reopen_and_both_group_files_missing(self):
        # This only exercises the independent index API. It does not remove
        # real Raft group files or demonstrate that Raft consults this index.
        x = self.create()
        self.assertEqual(self.lib.rsi_record(x, 0), 0)
        self.assertEqual(self.lib.rsi_record(x, 1951501), 0)
        self.assertEqual(self.lib.rsi_record(x, 1951501), -1)
        self.lib.rsi_close(x)
        # Simulate the two group-specific files both disappearing. The index
        # remains; the future caller must treat a known group as non-new.
        self.assertFalse((self.path / 'pg_raft_seen.1951501').exists())
        self.assertFalse((self.path / 'pg_raft_hardstate.1951501').exists())
        x = self.reopen(2)
        self.assertTrue(x)
        self.assertEqual(self.lib.rsi_contains(x, 1951501), 1)
        self.assertEqual(self.lib.rsi_contains(x, 1951502), 0)
        count = ctypes.c_uint64()
        self.assertEqual(self.lib.rsi_count(x, ctypes.byref(count)), 0)
        self.assertEqual(count.value, 2)
        self.lib.rsi_close(x)
        self.assertFalse(self.reopen(3), 'trusted floor must reject a shorter history')

    def test_missing_or_partial_files_are_never_reinitialized(self):
        self.assertFalse(self.reopen())
        self.assertEqual(list(self.path.iterdir()), [])
        x = self.create()
        self.assertEqual(self.lib.rsi_record(x, 3), 0)
        self.lib.rsi_close(x)
        original = {n: (self.path / n).read_bytes() for n in (LOCK, DATA, ANCHOR)}
        for name in (LOCK, DATA, ANCHOR):
            with self.subTest(missing=name):
                (self.path / name).unlink()
                self.assertFalse(self.reopen())
                self.assertFalse(self.lib.rsi_create(self.p, 123456, self.node))
                (self.path / name).write_bytes(original[name])
        (self.path / NEXT).write_bytes(b'interrupted')
        self.assertFalse(self.reopen(), 'unresolved anchor update must stop recovery')

    def test_create_rejects_pending_anchor_without_publishing_empty_history(self):
        for kind in ('file', 'directory', 'dangling_symlink'):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory(prefix='raft-seen-pending-') as d:
                p = Path(d)
                pending = p / NEXT
                if kind == 'file':
                    pending.write_bytes(b'interrupted transition')
                elif kind == 'directory':
                    pending.mkdir()
                else:
                    pending.symlink_to(p / 'missing')
                before = os.lstat(pending)
                self.assertFalse(self.lib.rsi_create(os.fsencode(p), 123456, self.node))
                after = os.lstat(pending)
                self.assertEqual((before.st_dev, before.st_ino), (after.st_dev, after.st_ino))
                self.assertFalse((p / LOCK).exists(), 'pre-existing evidence must be preserved without creating files')
                self.assertFalse((p / DATA).exists())
                self.assertFalse((p / ANCHOR).exists())

    def test_create_rechecks_pending_under_lock_and_before_publication(self):
        for fault, expect_created in ((300, False), (301, True)):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory(prefix='raft-seen-race-') as d:
                p = Path(d)
                self.lib.inject(fault)
                x = self.lib.rsi_create(os.fsencode(p), 123456, self.node)
                self.lib.inject(0)
                if x:
                    self.lib.rsi_close(x)
                self.assertFalse(x, 'a pending anchor must prevent publishing a new handle')
                self.assertTrue((p / NEXT).exists(), 'interrupted transition evidence must remain')
                self.assertTrue((p / LOCK).exists())
                self.assertEqual((p / DATA).exists(), expect_created)
                self.assertEqual((p / ANCHOR).exists(), expect_created)
                self.assertFalse(self.lib.rsi_open(os.fsencode(p), 123456, self.node, 0))

    def test_corruption_truncation_identity_and_exclusive_lock(self):
        x = self.create()
        self.assertEqual(self.lib.rsi_record(x, 12), 0)
        self.assertFalse(self.reopen(), 'same-process second handle must not bypass flock')
        self.lib.rsi_close(x)
        original = (self.path / DATA).read_bytes()
        for cut in (0, 1, 39, 40, 41, len(original) - 1):
            with self.subTest(cut=cut):
                (self.path / DATA).write_bytes(original[:cut])
                self.assertFalse(self.reopen())
        corrupted = bytearray(original)
        corrupted[-1] ^= 1
        (self.path / DATA).write_bytes(corrupted)
        self.assertFalse(self.reopen())
        (self.path / DATA).write_bytes(original)
        wrong = (ctypes.c_ubyte * 16)(*range(2, 18))
        self.assertFalse(self.lib.rsi_open(self.p, 123456, wrong, 0))
        self.assertFalse(self.lib.rsi_open(self.p, 999, self.node, 0))

    def test_io_failure_poison_and_recovery_revalidation(self):
        for fault in (1, 2, 3, 100):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory(prefix='raft-seen-fault-') as d:
                p = os.fsencode(d)
                x = self.lib.rsi_create(p, 123456, self.node)
                self.assertTrue(x)
                self.lib.inject(fault)
                self.assertEqual(self.lib.rsi_record(x, 7), -1)
                self.assertEqual(self.lib.rsi_contains(x, 7), -1, 'failed handle must remain poisoned')
                self.lib.inject(0)
                self.lib.rsi_close(x)
                # Failures before anchor rename leave an incomplete transition;
                # parent-dir fsync failure after rename is a valid but unknown
                # outcome that can be accepted only after re-sync on open.
                if fault == 3:
                    self.lib.inject(1)
                    self.assertFalse(self.lib.rsi_open(p, 123456, self.node, 0))
                    self.lib.inject(0)
                    y = self.lib.rsi_open(p, 123456, self.node, 0)
                    self.assertTrue(y)
                    self.assertEqual(self.lib.rsi_contains(y, 7), 1)
                    self.lib.rsi_close(y)
                else:
                    self.assertFalse(self.lib.rsi_open(p, 123456, self.node, 0))

    def test_short_writes_are_completed(self):
        x = self.create()
        self.lib.inject(200)
        self.assertEqual(self.lib.rsi_record(x, 9), 0)
        self.lib.inject(0)
        self.lib.rsi_close(x)
        x = self.reopen()
        self.assertTrue(x)
        self.assertEqual(self.lib.rsi_contains(x, 9), 1)
        self.lib.rsi_close(x)

    def test_offline_one_component_repair_preserves_history(self):
        x = self.create()
        for group in (0, 7, 1951501):
            self.assertEqual(self.lib.rsi_record(x, group), 0)
        self.lib.rsi_close(x)
        with tempfile.TemporaryDirectory(prefix='raft-seen-backup-') as parent:
            backup = Path(parent) / 'backup'
            shutil.copytree(self.path, backup)
            for name in (LOCK, DATA, ANCHOR):
                with self.subTest(name=name):
                    target = Path(parent) / f'target-{name}'
                    shutil.copytree(backup, target)
                    (target / name).unlink()
                    self.assertEqual(self.lib.rsi_restore_one_component(
                        os.fsencode(target), os.fsencode(backup), 123456, self.node), 0,
                        f'errno={ctypes.get_errno()}')
                    y = self.lib.rsi_open(os.fsencode(target), 123456, self.node, 3)
                    self.assertTrue(y)
                    for group in (0, 7, 1951501):
                        self.assertEqual(self.lib.rsi_contains(y, group), 1)
                    self.lib.rsi_close(y)
                    self.assertEqual((target / name).read_bytes(), (backup / name).read_bytes())

            damaged = Path(parent) / 'damaged'
            shutil.copytree(backup, damaged)
            (damaged / DATA).write_bytes(b'bad history')
            self.assertEqual(self.lib.rsi_restore_one_component(
                os.fsencode(damaged), os.fsencode(backup), 123456, self.node), 0)
            evidence = list(damaged.glob('pg_raft_history_damaged.*'))
            self.assertEqual(len(evidence), 1)
            self.assertEqual(evidence[0].read_bytes(), b'bad history')

    def test_offline_repair_rejects_multiple_losses_and_live_node(self):
        x = self.create()
        self.assertEqual(self.lib.rsi_record(x, 8), 0)
        self.lib.rsi_close(x)
        with tempfile.TemporaryDirectory(prefix='raft-seen-backup-') as parent:
            backup = Path(parent) / 'backup'
            shutil.copytree(self.path, backup)
            (self.path / DATA).unlink()
            (self.path / ANCHOR).unlink()
            self.assertEqual(self.lib.rsi_restore_one_component(
                self.p, os.fsencode(backup), 123456, self.node), -1)
            self.assertFalse((self.path / DATA).exists())
            self.assertFalse((self.path / ANCHOR).exists())
            (self.path / DATA).write_bytes((backup / DATA).read_bytes())
            (self.path / ANCHOR).write_bytes((backup / ANCHOR).read_bytes())
            (self.path / 'postmaster.pid').write_text('active marker')
            (self.path / DATA).unlink()
            self.assertEqual(self.lib.rsi_restore_one_component(
                self.p, os.fsencode(backup), 123456, self.node), -1)
            self.assertFalse((self.path / DATA).exists())


if __name__ == '__main__':
    unittest.main(verbosity=2)
