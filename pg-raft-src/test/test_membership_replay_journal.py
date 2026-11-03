#!/usr/bin/env python3
"""Run RDL/membership recovery against files in a temporary directory only."""
from pathlib import Path
import subprocess
import tempfile
root = Path(__file__).resolve().parents[1]
with tempfile.TemporaryDirectory() as d:
    binary = Path(d) / 'test'
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),
                    str(root/'src/raft_membership.c'),str(root/'src/raft_membership_replay.c'),
                    str(root/'src/raft_durable_log.c'),str(root/'test/test_membership_replay_journal.c'),
                    '-o',str(binary)],check=True)
    subprocess.run([str(binary),str(Path(d)/'journal')],check=True)
