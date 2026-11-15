"""Run the corrected control-RDL historical identity component test.

Uses only the designated disposable container and temporary directories inside
its fixture. This is not an integration test of PostgreSQL apply or admission.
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
assert os.geteuid() != 0 and Path('/.dockerenv').exists()
assert socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out = root / 'evidence/node-status-history-r541'
out.mkdir(exist_ok=False)
source = Path('/source/pg-raft-src')
paths = [source / 'test/test_node_status_history.py', source / 'src/raft_node_identity_rdl.c',
         source / 'include/raft_node_identity_rdl.h']
record = {'scope': __doc__, 'started': time.time(), 'passed': False,
          'sha256': {str(p.relative_to(source)): hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}}

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(record, ensure_ascii=False, indent=2))
    os.replace(tmp, out / 'result.json')

try:
    save()
    with (out / 'test.log').open('x') as log:
        p = subprocess.run(['python3', '-B', str(paths[0])], stdout=log, stderr=subprocess.STDOUT,
                           env=dict(os.environ, TMPDIR=str(root), PYTHONDONTWRITEBYTECODE='1'),
                           timeout=300, check=False)
    record['returncode'] = p.returncode
    assert p.returncode == 0, 'test failed; retain test.log'
    record['passed'] = True
except BaseException as exc:
    record['error'] = repr(exc)
    record['traceback'] = traceback.format_exc()
    raise
finally:
    record['finished'] = time.time()
    save()

print(json.dumps({'passed': record['passed'], 'evidence': str(out)}))
