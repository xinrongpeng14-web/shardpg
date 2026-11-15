"""Archive r535 private compile and r536 component tests, not the object file."""
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import time

root = Path('/work/scale-e2e-v8')
assert os.geteuid() != 0 and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
base = root / 'evidence'
compile_dir = base / 'compile-ack-diagnostic-r535'
test_dir = base / 'test-ack-diagnostic-r536'
compile_result = json.loads((compile_dir / 'result.json').read_text())
test_result = json.loads((test_dir / 'result.json').read_text())
source = Path('/source/pg-raft-src/src/raft_consensus.c')
sha = lambda raw: hashlib.sha256(raw).hexdigest()
assert compile_result['passed'] and test_result['passed']
assert compile_result['source_sha256'] == test_result['source_sha256'] == sha(source.read_bytes())
tests = ('test_ack_rpc_diagnostics.py', 'test_rpc_result_boundary.py',
         'test_heartbeat_ack_deadline.py')
for name in tests:
    assert test_result['test_sha256'][name] == sha((source.parent.parent / 'test' / name).read_bytes())
out = Path('/work/evidence_fixed_prefix_ack_r537')
out.mkdir(exist_ok=False)
secret = re.compile(rb'(?:password\s*=\s*[^\s,;]+|postgres(?:ql)?://[^\s/@:]+:[^\s/@]+@)', re.I)
files = {}
redacted = []
for path in [compile_dir / 'result.json', compile_dir / 'compile.log', test_dir / 'result.json'] + \
            [test_dir / (name + '.log') for name in tests]:
    assert path.is_file() and not path.is_symlink() and path.resolve() == path
    raw = path.read_bytes()
    if path.suffix == '.json':
        json.loads(raw)
    exported = raw
    if secret.search(exported):
        exported = secret.sub(b'[credential redacted]', exported)
        redacted.append(str(path.relative_to(base)))
    if path.suffix == '.json':
        json.loads(exported)
    relative = path.relative_to(base)
    dest = out / relative
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(exported)
    files[str(relative)] = {'source_sha256': sha(raw), 'export_sha256': sha(exported),
                            'source_bytes': len(raw), 'export_bytes': len(exported)}
(out / 'sha256.json').write_text(json.dumps({'scope': __doc__, 'created': time.time(),
    'source_sha256': compile_result['source_sha256'], 'redacted': redacted, 'files': files}, indent=2))
assert all(sha((out / name).read_bytes()) == value['export_sha256'] for name, value in files.items())
print(json.dumps({'files': len(files), 'redactions': len(redacted), 'output': str(out)}))
