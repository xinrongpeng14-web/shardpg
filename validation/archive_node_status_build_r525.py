"""Archive the entire node-status rejected candidate r523 evidence directory, redacting credentials.

Does not open a password file or contact any database; source files stay intact.
The manifest records hashes both before redaction and for exported bytes.
"""
import hashlib
import json
import pathlib
import re
import socket

assert socket.gethostname() == '118ac2a4668c'
root = pathlib.Path('/work/scale-e2e-v8')
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
source = root / 'evidence/node-status-component-r523'
out = pathlib.Path('/work/evidence_node_status_build_r525')
out.mkdir(exist_ok=False)
secret_key = re.compile(r'^(?:(?:pg)?password|passwd|pwd|access_?token|secret_?token)$', re.I)
patterns = (
    re.compile(r'(\b(?:postgres(?:ql)?|https?)://[^\s/@:]+:)[^\s/@]+(@)', re.I),
    re.compile(r'(\b(?:pgpassword|password|passwd|pwd)\s*=\s*)(?:\'[^\']*\'|"[^"]*"|[^\s,;]+)', re.I),
    re.compile(r'(?m)^([^:\s]+:[^:\s]+:[^:\s]+:[^:\s]+:)[^:\s]+$'),
)
redactions = [0]


def redact_text(value):
    def replace(match):
        redactions[0] += 1
        return match.group(1) + '[REDACTED]' + (match.group(2) if match.lastindex == 2 else '')
    for pattern in patterns:
        value = pattern.sub(replace, value)
    return value


def redact_json(value):
    if isinstance(value, dict):
        result = {}
        for key, item in value.items():
            if secret_key.fullmatch(key):
                result[key] = '[REDACTED]'
                redactions[0] += 1
            else:
                result[key] = redact_json(item)
        return result
    if isinstance(value, list):
        return [redact_json(item) for item in value]
    if isinstance(value, str):
        return redact_text(value)
    return value


assert sorted(p.name for p in source.iterdir()) == ['build.log', 'result.json']
manifest = {'scope': __doc__, 'files': {}}
for name in ('result.json', 'build.log'):
    path = source / name
    assert path.is_file() and not path.is_symlink()
    raw = path.read_bytes()
    previous = redactions[0]
    if name.endswith('.json'):
        sanitized = (json.dumps(redact_json(json.loads(raw)), ensure_ascii=False, indent=2) + '\n').encode()
        json.loads(sanitized)
    else:
        sanitized = redact_text(raw.decode('utf-8')).encode()
    dest = out / name
    with dest.open('xb') as f:
        f.write(sanitized)
    manifest['files'][name] = {'source_sha256': hashlib.sha256(raw).hexdigest(),
        'export_sha256': hashlib.sha256(sanitized).hexdigest(), 'export_bytes': len(sanitized),
        'redactions': redactions[0] - previous}
(out / 'sha256.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + '\n')
print(json.dumps({'output': str(out), 'files': manifest['files']}, ensure_ascii=False))
