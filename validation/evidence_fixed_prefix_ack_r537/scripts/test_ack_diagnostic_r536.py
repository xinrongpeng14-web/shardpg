"""Archive private component checks for the fixed-prefix ACK change.

This does not connect to, start, stop, install, or modify database nodes. The
tests use local C doubles and do not prove multi-node or durable ACK safety.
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
out = root / 'evidence/test-ack-diagnostic-r536'
out.mkdir(exist_ok=False)
source = Path('/source/pg-raft-src/src/raft_consensus.c')
testdir = Path('/source/pg-raft-src/test')
tests = ('test_ack_rpc_diagnostics.py', 'test_rpc_result_boundary.py',
         'test_heartbeat_ack_deadline.py')
digest = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
result = {'scope': __doc__, 'started': time.time(), 'source_sha256': digest(source),
          'test_sha256': {name: digest(testdir / name) for name in tests},
          'steps': [], 'passed': False}


def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    tmp.replace(out / 'result.json')


try:
    save()
    for name in tests:
        step = {'test': name, 'started': time.time()}
        result['steps'].append(step)
        save()
        with (out / (name + '.log')).open('x') as log:
            proc = subprocess.run(['python3', str(testdir / name)], stdout=log,
                stderr=subprocess.STDOUT, check=False, timeout=120,
                env=dict(os.environ, TMPDIR=str(root), PYTHONDONTWRITEBYTECODE='1'))
        step.update({'finished': time.time(), 'returncode': proc.returncode})
        save()
        assert proc.returncode == 0, name + ' failed; retain its original log'
        assert digest(source) == result['source_sha256'], 'source changed during tests'
        assert digest(testdir / name) == result['test_sha256'][name], 'test changed during run'
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()

print(json.dumps({'passed': result['passed'], 'evidence': str(out)}))
