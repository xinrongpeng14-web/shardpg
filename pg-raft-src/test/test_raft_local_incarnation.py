#!/usr/bin/env python3
"""Local replica incarnation ledger durability and stale-rejoin boundaries."""
import ctypes
import errno
import fcntl
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import uuid

ROOT = Path(__file__).resolve().parents[1]


class Identity(ctypes.Structure):
    _fields_ = [('system_identifier', ctypes.c_uint64),
                ('node_id', ctypes.c_uint32),
                ('cluster_uuid', ctypes.c_ubyte * 16)]


class Record(ctypes.Structure):
    _fields_ = [('group_id', ctypes.c_uint64),
                ('group_generation', ctypes.c_uint64),
                ('local_incarnation', ctypes.c_uint64),
                ('sequence', ctypes.c_uint64),
                ('authorization_group_id', ctypes.c_uint64),
                ('authorization_index', ctypes.c_uint64),
                ('authorization_term', ctypes.c_uint64),
                ('state', ctypes.c_uint32),
                ('request_id', ctypes.c_ubyte * 16)]


def raw_uuid(value):
    return (ctypes.c_ubyte * 16).from_buffer_copy(uuid.UUID(value).bytes)


class LocalIncarnationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cc = shutil.which(os.environ.get('CC', 'cc'))
        if cc is None:
            raise unittest.SkipTest('C compiler unavailable')
        cls.build = tempfile.TemporaryDirectory(prefix='raft-local-inc-build-')
        so = Path(cls.build.name) / 'local_incarnation.so'
        subprocess.run([cc, '-std=c11', '-Wall', '-Wextra', '-Werror',
                        '-shared', '-fPIC', '-DRLI_TESTING', '-I', str(ROOT / 'include'),
                        str(ROOT / 'src/raft_local_incarnation.c'), '-o', str(so)],
                       check=True, capture_output=True, text=True)
        lib = ctypes.CDLL(str(so), use_errno=True)
        lib.rli_create.argtypes = [ctypes.c_char_p, ctypes.POINTER(Identity)]
        lib.rli_create.restype = ctypes.c_int
        lib.rli_get.argtypes = [ctypes.c_char_p, ctypes.POINTER(Identity),
                                ctypes.c_uint64, ctypes.POINTER(Record)]
        lib.rli_get.restype = ctypes.c_int
        lib.rli_try_get.argtypes = lib.rli_get.argtypes
        lib.rli_try_get.restype = ctypes.c_int
        lib.rli_validate_store.argtypes = [ctypes.c_char_p, ctypes.POINTER(Identity)]
        lib.rli_validate_store.restype = ctypes.c_int
        lib.rli_export_history.argtypes = [ctypes.c_char_p, ctypes.POINTER(Identity),
                                           ctypes.POINTER(ctypes.c_void_p),
                                           ctypes.POINTER(ctypes.c_size_t),
                                           ctypes.POINTER(ctypes.c_uint64)]
        lib.rli_export_history.restype = ctypes.c_int
        lib.rli_export_history_prefix.argtypes = [ctypes.c_char_p, ctypes.POINTER(Identity),
                                                  ctypes.c_uint64,
                                                  ctypes.POINTER(ctypes.c_void_p),
                                                  ctypes.POINTER(ctypes.c_size_t)]
        lib.rli_export_history_prefix.restype = ctypes.c_int
        lib.rli_list.argtypes = [ctypes.c_char_p, ctypes.POINTER(Identity),
                                 ctypes.POINTER(ctypes.POINTER(Record)),
                                 ctypes.POINTER(ctypes.c_size_t)]
        lib.rli_list.restype = ctypes.c_int
        lib.rli_node_retirement.argtypes = [ctypes.c_char_p, ctypes.POINTER(Identity),
                                             ctypes.POINTER(Record)]
        lib.rli_node_retirement.restype = ctypes.c_int
        lib.rli_try_retire_node.argtypes = [ctypes.c_char_p, ctypes.POINTER(Identity),
                                             ctypes.c_uint64, ctypes.c_uint64,
                                             ctypes.c_void_p, ctypes.POINTER(Record)]
        lib.rli_try_retire_node.restype = ctypes.c_int
        lib.rli_transition.argtypes = [ctypes.c_char_p, ctypes.POINTER(Identity),
                                       ctypes.c_uint64, ctypes.c_uint64,
                                       ctypes.c_uint64, ctypes.c_uint32,
                                       ctypes.c_uint64,
                                       ctypes.c_uint64, ctypes.c_uint64,
                                       ctypes.c_void_p, ctypes.POINTER(Record)]
        lib.rli_transition.restype = ctypes.c_int
        lib.rli_try_transition.argtypes = lib.rli_transition.argtypes
        lib.rli_try_transition.restype = ctypes.c_int
        lib.rli_validate_active.argtypes = [ctypes.c_char_p, ctypes.POINTER(Identity),
                                            ctypes.c_uint64, ctypes.c_uint64,
                                            ctypes.c_uint64]
        lib.rli_validate_active.restype = ctypes.c_int
        lib.rli_restore_one_component.argtypes = [ctypes.c_char_p, ctypes.c_char_p,
                                                   ctypes.POINTER(Identity),
                                                   ctypes.c_char_p]
        lib.rli_restore_one_component.restype = ctypes.c_int
        lib.rli_test_set_exit_stage.argtypes = [ctypes.c_int]
        lib.rli_test_set_pause_after_load_ms.argtypes = [ctypes.c_int]
        lib.rli_test_set_pause_notify_fd.argtypes = [ctypes.c_int]
        cls.lib = lib

    @classmethod
    def tearDownClass(cls):
        cls.build.cleanup()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='raft-local-inc-case-')
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)
        self.dirname = os.fsencode(self.path)
        self.id = Identity(123456789, 47,
                           raw_uuid('51f02f06-5dad-4aa5-91ec-280ff6499f33'))
        self.assertEqual(self.lib.rli_create(self.dirname, ctypes.byref(self.id)), 0)

    def get(self, gid):
        row = Record()
        rc = self.lib.rli_get(self.dirname, ctypes.byref(self.id), gid,
                              ctypes.byref(row))
        return rc, row

    def transition(self, gid, gen, expected, state, index, term, request,
                   auth_group=None):
        row = Record()
        if auth_group is None:
            auth_group = 0 if expected == 0 else gid
        rc = self.lib.rli_transition(self.dirname, ctypes.byref(self.id),
                                     gid, gen, expected, state, auth_group,
                                     index, term,
                                     raw_uuid(request), ctypes.byref(row))
        return rc, row

    def inventory(self):
        rows = ctypes.POINTER(Record)()
        count = ctypes.c_size_t(999)
        rc = self.lib.rli_list(self.dirname, ctypes.byref(self.id),
                               ctypes.byref(rows), ctypes.byref(count))
        saved_errno = ctypes.get_errno()
        if rc < 0:
            self.assertFalse(rows)
            self.assertEqual(count.value, 0)
        values = [(rows[i].group_id, rows[i].state, rows[i].local_incarnation,
                   rows[i].sequence) for i in range(count.value)]
        if rows:
            libc = ctypes.CDLL(None)
            libc.free.argtypes = [ctypes.c_void_p]
            libc.free(rows)
        return rc, values, saved_errno

    def seal_node(self, request, index=5000, term=9):
        row = Record()
        rc = self.lib.rli_try_retire_node(self.dirname, ctypes.byref(self.id),
                                          index, term, raw_uuid(request), ctypes.byref(row))
        return rc, row

    def node_seal(self):
        row = Record()
        rc = self.lib.rli_node_retirement(self.dirname, ctypes.byref(self.id), ctypes.byref(row))
        return rc, row

    def test_export_canonical_historical_prefix(self):
        ptr, size, seq = ctypes.c_void_p(), ctypes.c_size_t(), ctypes.c_uint64()
        libc = ctypes.CDLL(None)
        libc.free.argtypes = [ctypes.c_void_p]
        rc = self.lib.rli_export_history(self.dirname, ctypes.byref(self.id),
                                         ctypes.byref(ptr), ctypes.byref(size), ctypes.byref(seq))
        self.assertEqual(rc, 0)
        self.assertEqual(seq.value, 0)
        initial = ctypes.string_at(ptr, size.value)
        libc.free(ptr)
        self.assertEqual(self.transition(123, 1, 0, 1, 7, 2,
                                         'f31cb508-4fee-43e9-93cb-0abe1ec288db')[0], 0)
        previous = (self.path / 'pg_raft_local_incarnation.history').read_bytes()
        self.assertEqual(self.transition(124, 1, 0, 1, 8, 2,
                                         'dd211d6a-7b9f-41b6-b49a-f6d01eff5182')[0], 0)
        for boundary, expected in ((0, initial), (1, previous)):
            ptr, size = ctypes.c_void_p(), ctypes.c_size_t()
            rc = self.lib.rli_export_history_prefix(self.dirname, ctypes.byref(self.id),
                                                     boundary, ctypes.byref(ptr), ctypes.byref(size))
            self.assertEqual(rc, 0)
            self.assertEqual(ctypes.string_at(ptr, size.value), expected)
            libc.free(ptr)
        ptr, size = ctypes.c_void_p(), ctypes.c_size_t()
        self.assertEqual(self.lib.rli_export_history_prefix(self.dirname, ctypes.byref(self.id),
                                                             3, ctypes.byref(ptr), ctypes.byref(size)), -1)
        self.assertEqual(ctypes.get_errno(), errno.ESTALE)
        self.assertFalse(ptr.value)
        history = self.path / 'pg_raft_local_incarnation.history'
        history.write_bytes(history.read_bytes()[:-1])
        self.assertEqual(self.lib.rli_export_history_prefix(self.dirname, ctypes.byref(self.id),
                                                             1, ctypes.byref(ptr), ctypes.byref(size)), -1)

    def test_node_seal_is_terminal_idempotent_and_does_not_invent_identity(self):
        request = str(uuid.uuid4())
        self.assertEqual(self.node_seal()[0], 0)
        self.assertEqual(self.seal_node(request, index=0)[0], -1)
        self.assertEqual(self.seal_node(request, term=0)[0], -1)
        rc, seal = self.seal_node(request)
        self.assertEqual(rc, 0)
        self.assertEqual((seal.group_id, seal.state, seal.sequence), (0, 4, 1))
        saved = {p.name: p.read_bytes() for p in self.path.glob('pg_raft_local*')}
        self.assertEqual(self.node_seal()[0], 1)
        self.assertEqual(self.inventory()[:2], (0, [(0, 4, 1, 1)]))
        self.assertEqual(self.seal_node(request)[1].sequence, 1)
        self.assertEqual(self.seal_node(str(uuid.uuid4()))[0], -1)
        self.assertEqual(ctypes.get_errno(), errno.ESTALE)
        self.assertEqual(self.seal_node(request, index=5001)[0], -1)
        for state in (1, 3):
            self.assertEqual(self.transition(991, 992, 0, state, 5010, 10,
                                             str(uuid.uuid4()))[0], -1)
            self.assertEqual(ctypes.get_errno(), errno.ESTALE)
        self.assertEqual({p.name: p.read_bytes() for p in self.path.glob('pg_raft_local*')}, saved)
        for component in ('lock', 'history', 'witness'):
            path = self.path / ('pg_raft_local_incarnation.' + component)
            contents = path.read_bytes(); path.unlink()
            self.assertEqual(self.node_seal()[0], -1)
            self.assertEqual(self.seal_node(request)[0], -1)
            self.assertFalse(path.exists())
            path.write_bytes(contents)
        foreign = Identity(self.id.system_identifier, 48, self.id.cluster_uuid)
        self.assertEqual(self.lib.rli_node_retirement(self.dirname, ctypes.byref(foreign),
                                                      ctypes.byref(Record())), -1)

    def test_node_seal_requires_every_current_data_incarnation_retired(self):
        request = str(uuid.uuid4())
        for gid, state in ((101, 1), (102, 3)):
            self.assertEqual(self.transition(gid, gid+1, 0, state, 10, 2, str(uuid.uuid4()))[0], 0)
        for gid in (101, 102):
            self.assertEqual(self.seal_node(request)[0], -1)
            self.assertEqual(ctypes.get_errno(), errno.EBUSY)
            self.assertEqual(self.transition(gid, gid+1, 1, 2, 20, 3, str(uuid.uuid4()))[0], 0)
        self.assertEqual(self.seal_node(request)[0], 0)
        self.assertEqual(self.node_seal()[1].sequence, 5)
        self.assertEqual(self.transition(101, 102, 1, 3, 30, 4, str(uuid.uuid4()))[0], -1)
        self.assertEqual(ctypes.get_errno(), errno.ESTALE)
        self.assertEqual(self.get(101)[1].state, 2)

    def test_node_seal_process_exit_and_lost_reply_recover_same_request(self):
        for stage in (1, 2, 3, 4):
            with self.subTest(stage=stage), tempfile.TemporaryDirectory(dir=self.path) as directory:
                old = self.dirname; self.dirname = os.fsencode(directory)
                try:
                    self.assertEqual(self.lib.rli_create(self.dirname, ctypes.byref(self.id)), 0)
                    request = str(uuid.uuid4()); child = os.fork()
                    if child == 0:
                        self.lib.rli_test_set_exit_stage(stage)
                        self.seal_node(request)
                        os._exit(99)
                    status = os.waitpid(child, 0)[1]
                    self.assertTrue(os.WIFEXITED(status))
                    self.assertEqual(os.WEXITSTATUS(status), 80 + stage)
                    self.assertEqual(self.node_seal()[0], int(stage != 1))
                    self.assertEqual(self.seal_node(request)[0], 0)
                    self.assertEqual(self.node_seal()[1].sequence, 1)
                    self.assertEqual(self.transition(991, 992, 0, 1, 6000, 10, str(uuid.uuid4()))[0], -1)
                finally:
                    self.dirname = old

    def test_node_seal_and_new_admission_share_one_exclusive_publication_lock(self):
        for seal_first in (False, True):
            with self.subTest(seal_first=seal_first), tempfile.TemporaryDirectory(dir=self.path) as directory:
                old = self.dirname; self.dirname = os.fsencode(directory)
                try:
                    self.assertEqual(self.lib.rli_create(self.dirname, ctypes.byref(self.id)), 0)
                    request = str(uuid.uuid4()); admission = str(uuid.uuid4())
                    read_fd, write_fd = os.pipe(); child = os.fork()
                    if child == 0:
                        os.close(read_fd)
                        self.lib.rli_test_set_pause_after_load_ms(400)
                        self.lib.rli_test_set_pause_notify_fd(write_fd)
                        rc = self.seal_node(request)[0] if seal_first else self.transition(991, 992, 0, 3, 10, 2, admission)[0]
                        os._exit(0 if rc == 0 else 99)
                    os.close(write_fd)
                    try:
                        self.assertEqual(os.read(read_fd, 1), b'R')
                        if seal_first:
                            rc = self.lib.rli_try_transition(self.dirname, ctypes.byref(self.id),
                                991, 992, 0, 3, 0, 10, 2, raw_uuid(admission), ctypes.byref(Record()))
                        else: rc = self.seal_node(request)[0]
                        self.assertEqual((rc, ctypes.get_errno()), (-1, errno.EAGAIN))
                    finally:
                        os.close(read_fd); self.assertEqual(os.waitpid(child, 0)[1], 0)
                    if seal_first:
                        self.assertEqual(self.transition(991, 992, 0, 3, 10, 2, admission)[0], -1)
                        self.assertEqual(ctypes.get_errno(), errno.ESTALE)
                    else:
                        self.assertEqual(self.seal_node(request)[0], -1)
                        self.assertEqual(ctypes.get_errno(), errno.EBUSY)
                finally:
                    self.dirname = old

    def test_inventory_returns_latest_state_and_refuses_partial_history(self):
        self.assertEqual(self.inventory()[:2], (0, []))
        for gid in (991, 88):
            self.assertEqual(self.transition(gid, gid + 1, 0, 1, gid, 2,
                                             str(uuid.uuid4()))[0], 0)
        self.assertEqual(self.transition(991, 992, 1, 2, 999, 3,
                                         str(uuid.uuid4()))[0], 0)
        self.assertEqual(self.inventory()[:2], (0, [(88, 1, 1, 2), (991, 2, 1, 3)]))
        self.assertEqual(self.transition(991, 992, 1, 3, 1000, 4,
                                         str(uuid.uuid4()))[0], 0)
        self.assertEqual(self.inventory()[:2], (0, [(88, 1, 1, 2), (991, 3, 2, 4)]))
        witness = self.path / 'pg_raft_local_incarnation.witness'
        saved = witness.read_bytes()
        witness.unlink()
        self.assertEqual(self.inventory()[0], -1)
        self.assertFalse(witness.exists(), 'enumeration must not invent a lost witness')
        witness.write_bytes(saved)
        self.assertEqual(self.inventory()[:2], (0, [(88, 1, 1, 2), (991, 3, 2, 4)]))

    def test_inventory_does_not_wait_for_a_concurrent_writer(self):
        ready_r, ready_w = os.pipe()
        done_r, done_w = os.pipe()
        child = os.fork()
        if child == 0:
            os.close(ready_r); os.close(done_w)
            with (self.path / 'pg_raft_local_incarnation.lock').open('r+b') as f:
                fcntl.lockf(f, fcntl.LOCK_EX)
                os.write(ready_w, b'1')
                os.read(done_r, 1)
            os._exit(0)
        os.close(ready_w); os.close(done_r)
        try:
            self.assertEqual(os.read(ready_r, 1), b'1')
            self.assertEqual(self.inventory(), (-1, [], errno.EAGAIN))
        finally:
            os.write(done_w, b'1'); os.close(done_w); os.close(ready_r)
            self.assertEqual(os.waitpid(child, 0)[1], 0)
        self.assertEqual(self.inventory()[:2], (0, []))

    def test_runtime_get_and_transition_do_not_wait_or_mutate_on_contention(self):
        request = str(uuid.uuid4())
        self.assertEqual(self.transition(991, 992, 0, 1, 10, 2, request)[0], 0)
        saved = (self.path / 'pg_raft_local_incarnation.history').read_bytes()
        for kind in (fcntl.LOCK_EX, fcntl.LOCK_SH):
            ready_r, ready_w = os.pipe()
            done_r, done_w = os.pipe()
            child = os.fork()
            if child == 0:
                os.close(ready_r); os.close(done_w)
                with (self.path / 'pg_raft_local_incarnation.lock').open('r+b') as f:
                    fcntl.lockf(f, kind); os.write(ready_w, b'1'); os.read(done_r, 1)
                os._exit(0)
            os.close(ready_w); os.close(done_r)
            try:
                self.assertEqual(os.read(ready_r, 1), b'1')
                row = Record(); row.group_id = 777
                rc = self.lib.rli_try_get(self.dirname, ctypes.byref(self.id), 991, ctypes.byref(row))
                if kind == fcntl.LOCK_EX:
                    self.assertEqual((rc, ctypes.get_errno(), row.group_id), (-1, errno.EAGAIN, 777))
                else:
                    self.assertEqual((rc, row.group_id, row.sequence), (1, 991, 1))
                row = Record(); row.group_id = 777
                self.assertEqual(self.lib.rli_try_transition(self.dirname, ctypes.byref(self.id),
                    991, 992, 0, 1, 0, 10, 2, raw_uuid(request), ctypes.byref(row)), -1)
                self.assertEqual((ctypes.get_errno(), row.group_id), (errno.EAGAIN, 777))
                self.assertEqual((self.path / 'pg_raft_local_incarnation.history').read_bytes(), saved)
            finally:
                os.write(done_w, b'1'); os.close(done_w); os.close(ready_r)
                self.assertEqual(os.waitpid(child, 0)[1], 0)
        row = Record()
        self.assertEqual(self.lib.rli_try_transition(self.dirname, ctypes.byref(self.id),
            991, 992, 0, 1, 0, 10, 2, raw_uuid(request), ctypes.byref(row)), 0)
        self.assertEqual(row.sequence, 1)
        self.assertEqual((self.path / 'pg_raft_local_incarnation.history').read_bytes(), saved)

    def test_runtime_get_completes_only_valid_witness_gap(self):
        child = os.fork()
        if child == 0:
            self.lib.rli_test_set_exit_stage(2)
            self.transition(991, 992, 0, 1, 10, 2, str(uuid.uuid4()))
            os._exit(99)
        _, status = os.waitpid(child, 0)
        self.assertNotEqual(os.WEXITSTATUS(status), 99)
        row = Record()
        self.assertEqual(self.lib.rli_try_get(self.dirname, ctypes.byref(self.id), 991, ctypes.byref(row)), 1)
        self.assertEqual((row.sequence, row.state), (1, 1))
        self.assertEqual(self.lib.rli_validate_store(self.dirname, ctypes.byref(self.id)), 0)
        (self.path / 'pg_raft_local_incarnation.witness').unlink()
        row.group_id = 777
        self.assertEqual(self.lib.rli_try_get(self.dirname, ctypes.byref(self.id), 991, ctypes.byref(row)), -1)
        self.assertEqual(row.group_id, 777)
        self.assertFalse((self.path / 'pg_raft_local_incarnation.witness').exists())

    def test_lifecycle_idempotence_and_stale_replay(self):
        add = '11111111-1111-4111-8111-111111111111'
        remove = '22222222-2222-4222-8222-222222222222'
        readd = '33333333-3333-4333-8333-333333333333'
        self.assertEqual(self.get(991)[0], 0)
        rc, first = self.transition(991, 992, 0, 1, 10, 2, add)
        self.assertEqual(rc, 0)
        self.assertEqual((first.local_incarnation, first.sequence), (1, 1))
        self.assertEqual(self.transition(991, 992, 0, 1, 10, 2, add)[1].sequence, 1)
        self.assertEqual(self.transition(991, 992, 0, 1, 11, 2,
                         '44444444-4444-4444-8444-444444444444')[0], -1)
        self.assertEqual(self.lib.rli_validate_active(self.dirname, ctypes.byref(self.id),
                                                      991, 992, 1), 1)
        rc, retired = self.transition(991, 992, 1, 2, 12, 2, remove)
        self.assertEqual(rc, 0)
        self.assertEqual(retired.local_incarnation, 1)
        self.assertEqual(self.lib.rli_validate_active(self.dirname, ctypes.byref(self.id),
                                                      991, 992, 1), 0)
        self.assertEqual(self.transition(991, 992, 1, 2, 12, 2, remove)[1].sequence, 2)
        self.assertEqual(self.transition(991, 992, 1, 1, 15, 3, readd)[0], -1,
                         'a retired replica must stage before reactivation')
        self.assertEqual(self.transition(991, 992, 1, 3, 15, 3, readd,
                         auth_group=0)[0], -1,
                         'rejoin requires a committed data-group authorization')
        rc, staged = self.transition(991, 992, 1, 3, 15, 3, readd)
        self.assertEqual(rc, 0)
        self.assertEqual((staged.local_incarnation, staged.sequence), (2, 3))
        self.assertEqual(self.lib.rli_validate_active(self.dirname, ctypes.byref(self.id),
                                                      991, 992, 2), 0)
        self.assertEqual(self.transition(991, 992, 1, 3, 15, 3, readd)[1].sequence, 3)
        rc, second = self.transition(991, 992, 2, 1, 15, 3,
                         '77777777-7777-4777-8777-777777777777')
        self.assertEqual(rc, 0)
        self.assertEqual((second.local_incarnation, second.sequence), (2, 4))
        self.assertEqual(self.transition(991, 992, 2, 1, 15, 3,
                         '77777777-7777-4777-8777-777777777777')[1].sequence, 4)
        self.assertEqual(self.lib.rli_validate_active(self.dirname, ctypes.byref(self.id),
                                                      991, 992, 1), 0)
        self.assertEqual(self.lib.rli_validate_active(self.dirname, ctypes.byref(self.id),
                                                      991, 992, 2), 1)
        self.assertEqual(self.transition(991, 991, 2, 2, 16, 3,
                         '55555555-5555-4555-8555-555555555555')[0], -1)
        self.assertEqual(self.transition(991, 992, 1, 2, 16, 3,
                         '66666666-6666-4666-8666-666666666666')[0], -1)
        self.assertEqual(self.transition(992, 993, 0, 1, 17, 3, add)[0], -1,
                         'request IDs cannot be reused for another group')

    def test_authorization_positions_are_scoped_to_their_log_group(self):
        self.assertEqual(self.transition(401, 402, 0, 1, 500, 8,
                         'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', auth_group=0)[0], 0)
        rc, retired = self.transition(401, 402, 1, 2, 40, 2,
                         'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', auth_group=401)
        self.assertEqual(rc, 0, 'data-group index 40 cannot be compared to control index 500')
        self.assertEqual(retired.authorization_group_id, 401)
        self.assertEqual(self.transition(401, 402, 1, 3, 41, 2,
                         'cccccccc-cccc-4ccc-8ccc-cccccccccccc', auth_group=401)[0], 0)
        self.assertEqual(self.transition(401, 402, 2, 1, 41, 2,
                         'edededed-eded-4ded-8ded-edededededed', auth_group=401)[0], 0,
                         'activation may cite the committed learner event plus local baseline proof')
        self.assertEqual(self.transition(401, 402, 2, 2, 40, 2,
                         'dddddddd-dddd-4ddd-8ddd-dddddddddddd', auth_group=401)[0], -1)
        self.assertEqual(self.transition(402, 403, 0, 1, 1, 1,
                         'eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee', auth_group=401)[0], -1)

    def test_identity_missing_and_corrupt_components_fail_closed(self):
        history = self.path / 'pg_raft_local_incarnation.history'
        witness = self.path / 'pg_raft_local_incarnation.witness'
        lock = self.path / 'pg_raft_local_incarnation.lock'
        other = Identity(self.id.system_identifier, 48, self.id.cluster_uuid)
        row = Record()
        self.assertEqual(self.lib.rli_get(self.dirname, ctypes.byref(other), 991,
                                          ctypes.byref(row)), -1)
        for component in (history, witness, lock):
            original = component.read_bytes()
            component.unlink()
            self.assertEqual(self.get(991)[0], -1, component.name)
            component.write_bytes(original)
            damaged = bytearray(original)
            damaged[5] ^= 1
            component.write_bytes(damaged)
            self.assertEqual(self.get(991)[0], -1, component.name)
            component.write_bytes(original)
        self.assertEqual(self.get(991)[0], 0)

    def test_staging_is_nonvoting_and_can_be_cancelled(self):
        begin = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'
        cancel = 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb'
        restage = 'cccccccc-cccc-4ccc-8ccc-cccccccccccc'
        activate = 'dddddddd-dddd-4ddd-8ddd-dddddddddddd'
        rc, staged = self.transition(7001, 7002, 0, 3, 20, 4, begin,
                                     auth_group=7001)
        self.assertEqual(rc, 0)
        self.assertEqual(staged.local_incarnation, 1)
        self.assertEqual(self.lib.rli_validate_store(self.dirname,
                                                     ctypes.byref(self.id)), 0)
        self.assertEqual(self.lib.rli_validate_active(self.dirname, ctypes.byref(self.id),
                                                      7001, 7002, 1), 0)
        self.assertEqual(self.transition(7001, 7002, 1, 1, 19, 4, activate,
                         auth_group=7001)[0], -1, 'stale learner authorization refused')
        self.assertEqual(self.transition(7001, 7002, 1, 2, 21, 4, cancel,
                         auth_group=7001)[0], 0)
        rc, staged2 = self.transition(7001, 7002, 1, 3, 22, 4, restage,
                                      auth_group=7001)
        self.assertEqual(rc, 0)
        self.assertEqual(staged2.local_incarnation, 2)
        self.assertEqual(self.transition(7001, 7002, 2, 1, 22, 4, activate,
                         auth_group=7001)[0], 0)
        self.assertEqual(self.lib.rli_validate_active(self.dirname, ctypes.byref(self.id),
                                                      7001, 7002, 2), 1)

    def test_store_validation_is_nonblocking_and_detects_missing_component(self):
        self.assertEqual(self.lib.rli_validate_store(self.dirname,
                                                     ctypes.byref(self.id)), 0)
        lock = self.path / 'pg_raft_local_incarnation.lock'
        reader, writer = os.pipe()
        child = os.fork()
        if child == 0:
            os.close(reader)
            fd = os.open(lock, os.O_RDWR)
            fcntl.lockf(fd, fcntl.LOCK_EX)
            os.write(writer, b'L')
            os.close(writer)
            import time
            time.sleep(.3)
            os._exit(0)
        os.close(writer)
        self.assertEqual(os.read(reader, 1), b'L')
        os.close(reader)
        self.assertEqual(self.lib.rli_validate_store(self.dirname,
                                                     ctypes.byref(self.id)), -1)
        self.assertIn(ctypes.get_errno(), (errno.EAGAIN, errno.EACCES))
        os.waitpid(child, 0)
        self.assertEqual(self.lib.rli_validate_store(self.dirname,
                                                     ctypes.byref(self.id)), 0)
        reader, writer = os.pipe()
        child = os.fork()
        if child == 0:
            os.close(reader)
            fd = os.open(lock, os.O_RDONLY)
            fcntl.lockf(fd, fcntl.LOCK_SH)
            os.write(writer, b'R')
            os.close(writer)
            import time
            time.sleep(.2)
            os._exit(0)
        os.close(writer)
        self.assertEqual(os.read(reader, 1), b'R')
        os.close(reader)
        self.assertEqual(self.lib.rli_validate_store(self.dirname,
                                                     ctypes.byref(self.id)), 0,
                         'healthy concurrent readers should not reject admission')
        os.waitpid(child, 0)
        witness = self.path / 'pg_raft_local_incarnation.witness'
        old = witness.read_bytes()
        witness.unlink()
        self.assertEqual(self.lib.rli_validate_store(self.dirname,
                                                     ctypes.byref(self.id)), -1)
        self.assertEqual(ctypes.get_errno(), errno.ENOENT)
        witness.write_bytes(old)
        self.assertEqual(self.lib.rli_validate_store(self.dirname,
                                                     ctypes.byref(self.id)), 0)

    def test_store_validation_recovers_matching_history_ahead_witness(self):
        witness = self.path / 'pg_raft_local_incarnation.witness'
        old = witness.read_bytes()
        self.assertEqual(self.transition(7101, 7102, 0, 3, 30, 4,
                         '10101010-1010-4010-8010-101010101010',
                         auth_group=7101)[0], 0)
        advanced = witness.read_bytes()
        witness.write_bytes(old)
        self.assertEqual(self.lib.rli_validate_store(self.dirname,
                                                     ctypes.byref(self.id)), 0)
        self.assertEqual(witness.read_bytes(), advanced)

    def test_crash_windows_and_lost_reply_retry(self):
        cases = [(1, 1001, False), (2, 1002, True),
                 (3, 1003, True), (4, 1004, True)]
        for stage, gid, persisted in cases:
            req = str(uuid.uuid4())
            pid = os.fork()
            if pid == 0:
                self.lib.rli_test_set_exit_stage(stage)
                self.transition(gid, gid+1, 0, 1, gid, 2, req)
                os._exit(99)
            got_pid, status = os.waitpid(pid, 0)
            self.assertEqual(got_pid, pid)
            self.assertTrue(os.WIFEXITED(status))
            self.assertEqual(os.WEXITSTATUS(status), 80 + stage)
            rc, row = self.get(gid)
            self.assertEqual(rc, int(persisted), f'stage {stage}')
            if persisted:
                self.assertEqual(row.local_incarnation, 1)
            rc, retry = self.transition(gid, gid+1, 0, 1, gid, 2, req)
            self.assertEqual(rc, 0, f'stage {stage}')
            self.assertEqual(retry.local_incarnation, 1)
        self.assertEqual(self.get(1004)[0], 1)

    def test_partial_file_rollback_and_witness_catchup(self):
        history = self.path / 'pg_raft_local_incarnation.history'
        witness = self.path / 'pg_raft_local_incarnation.witness'
        old_history, old_witness = history.read_bytes(), witness.read_bytes()
        request = '99999999-9999-4999-8999-999999999999'
        self.assertEqual(self.transition(4001, 4002, 0, 1, 4001, 3, request)[0], 0)
        new_history, new_witness = history.read_bytes(), witness.read_bytes()
        history.write_bytes(old_history)
        self.assertEqual(self.get(4001)[0], -1,
                         'witness ahead of a rolled-back history must fail closed')
        history.write_bytes(new_history)
        self.assertEqual(self.get(4001)[0], 1)
        witness.write_bytes(old_witness)
        self.assertEqual(self.get(4001)[0], 1,
                         'history ahead after a crash may repair the old witness')
        self.assertEqual(witness.read_bytes(), new_witness)

    def test_concurrent_same_request_serializes(self):
        request = '77777777-7777-4777-8777-777777777777'
        children = []
        for _ in range(8):
            child = os.fork()
            if child == 0:
                rc, row = self.transition(2001, 2002, 0, 1, 2001, 3, request)
                os._exit(0 if rc == 0 and row.local_incarnation == 1 else 1)
            children.append(child)
        for child in children:
            _, status = os.waitpid(child, 0)
            self.assertEqual(os.WEXITSTATUS(status), 0)
        rc, row = self.get(2001)
        self.assertEqual((rc, row.sequence, row.local_incarnation), (1, 1, 1))

    def test_forced_overlap_distinct_groups_keeps_both_records(self):
        start_read, start_write = os.pipe()
        children = []
        for gid, request in ((2101, 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'),
                             (2102, 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb')):
            child = os.fork()
            if child == 0:
                os.close(start_write)
                os.read(start_read, 1)
                self.lib.rli_test_set_pause_after_load_ms(250)
                rc, _ = self.transition(gid, gid+1, 0, 1, gid, 3, request)
                os._exit(0 if rc == 0 else 1)
            children.append(child)
        os.close(start_read)
        os.write(start_write, b'go')
        os.close(start_write)
        for child in children:
            _, status = os.waitpid(child, 0)
            self.assertEqual(os.WEXITSTATUS(status), 0)
        first_rc, first = self.get(2101)
        second_rc, second = self.get(2102)
        self.assertEqual((first_rc, second_rc), (1, 1))
        self.assertEqual({first.sequence, second.sequence}, {1, 2})

    def test_write_error_does_not_advance_or_authorize(self):
        self.path.chmod(0o500)
        try:
            rc, _ = self.transition(3001, 3002, 0, 1, 3001, 3,
                                    '88888888-8888-4888-8888-888888888888')
            self.assertEqual(rc, -1)
            self.assertEqual(self.get(3001)[0], 0)
        finally:
            self.path.chmod(0o700)

    def test_component_loss_during_transition_cannot_be_overwritten(self):
        history = self.path / 'pg_raft_local_incarnation.history'
        original = history.read_bytes()
        notify_read, notify_write = os.pipe()
        child = os.fork()
        if child == 0:
            os.close(notify_read)
            self.lib.rli_test_set_pause_notify_fd(notify_write)
            self.lib.rli_test_set_pause_after_load_ms(300)
            rc, _ = self.transition(5001, 5002, 0, 1, 5001, 3,
                                    'ffffffff-ffff-4fff-8fff-ffffffffffff')
            os._exit(0 if rc == -1 else 1)
        os.close(notify_write)
        self.assertEqual(os.read(notify_read, 1), b'R')
        os.close(notify_read)
        history.unlink()
        _, status = os.waitpid(child, 0)
        self.assertEqual(os.WEXITSTATUS(status), 0)
        self.assertFalse(history.exists(), 'a stale in-memory copy must not hide loss')
        self.assertEqual(self.get(5001)[0], -1)
        history.write_bytes(original)
        self.assertEqual(self.get(5001)[0], 0)

    def test_lock_file_loss_during_transition_cannot_be_acknowledged(self):
        lock = self.path / 'pg_raft_local_incarnation.lock'
        original = lock.read_bytes()
        notify_read, notify_write = os.pipe()
        child = os.fork()
        if child == 0:
            os.close(notify_read)
            self.lib.rli_test_set_pause_notify_fd(notify_write)
            self.lib.rli_test_set_pause_after_load_ms(300)
            rc, _ = self.transition(5101, 5102, 0, 1, 5101, 3,
                                    'abababab-abab-4bab-8bab-abababababab')
            os._exit(0 if rc == -1 else 1)
        os.close(notify_write)
        self.assertEqual(os.read(notify_read, 1), b'R')
        os.close(notify_read)
        lock.unlink()
        _, status = os.waitpid(child, 0)
        self.assertEqual(os.WEXITSTATUS(status), 0)
        self.assertEqual(self.get(5101)[0], -1)
        lock.write_bytes(original)
        self.assertIn(self.get(5101)[0], (0, 1),
                      'a failed request may have durably written before losing its reply')

    def test_offline_exact_backup_repairs_one_component_only(self):
        self.assertEqual(self.transition(6001, 6002, 0, 1, 6001, 3,
                         '12121212-1212-4212-8212-121212121212')[0], 0)
        backup = self.path.parent / (self.path.name + '-backup')
        backup.mkdir()
        self.addCleanup(lambda: shutil.rmtree(backup, ignore_errors=True))
        names = ('lock', 'history', 'witness')
        for component in names:
            filename = 'pg_raft_local_incarnation.' + component
            shutil.copy2(self.path / filename, backup / filename)
        restore = lambda component: self.lib.rli_restore_one_component(
            self.dirname, os.fsencode(backup), ctypes.byref(self.id),
            component.encode())
        for component in names:
            path = self.path / ('pg_raft_local_incarnation.' + component)
            original = path.read_bytes()
            path.unlink()
            self.assertEqual(self.get(6001)[0], -1)
            self.assertEqual(restore(component), 0)
            self.assertEqual(path.read_bytes(), original)
            self.assertEqual(restore(component), -1, 'valid component is not overwritten')
            path.write_bytes(b'corrupt local component')
            self.assertEqual(restore(component), 0)
            self.assertEqual(path.read_bytes(), original)
            damaged = list(self.path.glob(path.name + '.damaged.*'))
            self.assertEqual(len(damaged), 1)
            self.assertEqual(damaged[0].read_bytes(), b'corrupt local component')
        self.assertEqual(self.get(6001)[0], 1)
        witness = self.path / 'pg_raft_local_incarnation.witness'
        original = witness.read_bytes()
        witness.unlink()
        (self.path / 'postmaster.pid').write_text('running')
        self.assertEqual(restore('witness'), -1)
        self.assertFalse(witness.exists())
        (self.path / 'postmaster.pid').unlink()
        self.assertEqual(restore('witness'), 0)
        self.assertEqual(witness.read_bytes(), original)
        self.assertEqual(self.transition(6002, 6003, 0, 1, 6002, 3,
                         '13131313-1313-4313-8313-131313131313')[0], 0)
        latest = witness.read_bytes()
        witness.unlink()
        self.assertEqual(restore('witness'), -1,
                         'a stale backup cannot repair after newer progress')
        witness.write_bytes(latest)
        self.assertEqual(self.get(6002)[0], 1)


if __name__ == '__main__':
    unittest.main(verbosity=2)
