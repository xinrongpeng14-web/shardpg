"""Archive completed status parser and private source compilation evidence."""
import hashlib
import json
import os
import re
import socket
from pathlib import Path

root = Path('/work/scale-e2e-v8')
assert os.geteuid() != 0 and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
base = root / 'evidence'
names = ['control-status-payload-r543', 'compile-projection-isolation-r544']
for name in names:
    result = json.loads((base / name / 'result.json').read_text())
    assert result['passed'] is True
    if name == names[0]:
        assert result['server_started'] is True and result['server_stopped'] is True
out = Path('/work/evidence_status_r545')
out.mkdir(exist_ok=False)
secret = re.compile(rb'(?:password\s*=\s*[^\s,;]+|postgres(?:ql)?://[^\s/@:]+:[^\s/@]+@)', re.I)
files, redacted = {}, []
for name in names:
    for path in sorted((base / name).iterdir()):
        if not path.is_file() or path.suffix not in ('.json', '.log'):
            continue
        raw = path.read_bytes()
        if path.suffix == '.json':
            json.loads(raw)
        if secret.search(raw):
            raw = secret.sub(b'[credential redacted]', raw)
            redacted.append(str(path.relative_to(base)))
        target = out / path.relative_to(base)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(raw)
        files[str(path.relative_to(base))] = {'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}
(out / 'sha256.json').write_text(json.dumps({'scope': __doc__, 'files': files,
                                            'redacted': redacted}, indent=2))
print(json.dumps({'files': len(files), 'output': str(out), 'redacted': len(redacted)}))
