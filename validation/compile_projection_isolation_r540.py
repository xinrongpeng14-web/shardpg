"""Compile the current Raft projection isolation and RPC diagnostics in a private disposable directory.

This compiles only raft_consensus.c against the private legacy-compatible test
headers. It does not link, install, start, stop, or modify any database node.
"""
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import time
import traceback

root = Path('/work/scale-e2e-v8')
assert os.geteuid() != 0 and socket.gethostname() == '118ac2a4668c'
assert Path('/.dockerenv').exists()
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and os.stat('/work').st_dev == os.stat('/').st_dev
source = Path('/source/pg-raft-src')
install = Path('/work/pg-install-r506-legacy')
assert install.resolve() == install and (install / 'include/postgresql/server/postgres.h').is_file()
out = root / 'evidence/compile-projection-isolation-r540'
out.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'source_sha256': hashlib.sha256(
    (source / 'src/raft_consensus.c').read_bytes()).hexdigest(), 'passed': False}


def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    tmp.replace(out / 'result.json')


try:
    save()
    command = ['gcc', '-O0', '-g0', '-fPIC', '-fvisibility=hidden', '-D_GNU_SOURCE',
        '-DSHARDPG_FAULT_TESTING', '-Werror=vla', '-I' + str(source / 'include'),
        '-I' + str(install / 'include'), '-I' + str(install / 'include/postgresql/server'),
        '-I' + str(install / 'include/postgresql/internal'), '-c',
        str(source / 'src/raft_consensus.c'), '-o', str(out / 'raft_consensus.o')]
    result['command'] = command
    save()
    with (out / 'compile.log').open('x') as log:
        proc = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT,
            env=dict(os.environ, TMPDIR=str(root)), timeout=600, check=False)
    result['returncode'] = proc.returncode
    assert proc.returncode == 0, 'private object compilation failed; inspect compile.log'
    result['object_sha256'] = hashlib.sha256((out / 'raft_consensus.o').read_bytes()).hexdigest()
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()

print(json.dumps({'passed': result['passed'], 'evidence': str(out)}))
