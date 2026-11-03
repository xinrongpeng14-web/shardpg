"""Exercise the installed initializer's ownership and durability boundaries."""
import contextlib
import io
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parents[1] / 'tools' / 'pg_raft_initdb'


class InitdbTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.data = self.root / 'new-data'
        self.bin = self.root / 'bin'
        self.bin.mkdir()
        for name in ('initdb', 'pg_controldata', 'pg_raft_init_history'):
            path = self.bin / name
            path.write_text('#!/bin/sh\nexit 99\n')
            path.chmod(0o700)
        self.calls = []

    def call(self, args=(), run=None):
        argv = [str(SCRIPT), '--pg-bin', str(self.bin), '--node-id', '47',
                '--cluster-uuid', '51f02f06-5dad-4aa5-91ec-280ff6499f33',
                '--bootstrap-voters', '1,2,3',
                '-D', str(self.data), '--', *args]
        with patch.object(sys, 'argv', argv), patch.object(subprocess, 'run', side_effect=run or self.fake), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            runpy.run_path(str(SCRIPT), run_name='__main__')

    def fake(self, cmd, **kwargs):
        self.calls.append(Path(cmd[0]).name)
        self.assertTrue(self.data.is_dir())
        return subprocess.CompletedProcess(cmd, 0, stdout='Database system identifier: 987654321\n')

    def test_initializes_history_after_owned_initdb(self):
        self.call(('--auth=scram-sha-256', '--no-locale'))
        self.assertEqual(self.calls, ['initdb', 'pg_controldata', 'pg_raft_init_history'])

    def test_refuses_existing_even_empty_or_dangling_symlink(self):
        self.data.mkdir()
        with self.assertRaises(SystemExit):
            self.call()
        self.data.rmdir()
        self.data.symlink_to(self.root / 'absent')
        with self.assertRaises(SystemExit):
            self.call()
        self.assertEqual(self.calls, [])
        self.assertTrue(self.data.is_symlink())

    def test_refuses_initdb_directory_and_sync_option_abbreviations(self):
        for arg in ('-Delsewhere', '--pgdata=elsewhere', '--pgd=elsewhere',
                    '--pg=elsewhere', '--no-s', '--no-sync', '--no-sync=1', '-N'):
            with self.subTest(arg=arg), self.assertRaises(SystemExit):
                self.call((arg,))
            self.assertFalse(self.data.exists())
        self.assertEqual(self.calls, [])

    def test_parent_sync_failure_stops_before_initdb_and_retains_directory(self):
        with patch.object(os, 'fsync', side_effect=OSError('injected parent sync failure')):
            with self.assertRaisesRegex(OSError, 'parent sync failure'):
                self.call()
        self.assertEqual(self.calls, [])
        self.assertTrue(self.data.is_dir())

    def test_replaced_directory_cannot_acquire_history(self):
        def replace(cmd, **kwargs):
            self.fake(cmd, **kwargs)
            self.data.rename(self.root / 'saved-original')
            self.data.mkdir()
        with self.assertRaisesRegex(SystemExit, 'identity changed'):
            self.call(run=replace)
        self.assertEqual(self.calls, ['initdb'])
        self.assertTrue((self.root / 'saved-original').is_dir())

    def test_failed_initdb_does_not_create_history(self):
        def failed(cmd, **kwargs):
            self.fake(cmd, **kwargs)
            raise subprocess.CalledProcessError(1, cmd)
        with self.assertRaises(subprocess.CalledProcessError):
            self.call(run=failed)
        self.assertEqual(self.calls, ['initdb'])
        self.assertTrue(self.data.is_dir())


if __name__ == '__main__':
    unittest.main()
