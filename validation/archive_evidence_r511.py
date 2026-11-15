"""Preserve node65 preparation and the first compatibility failure and diagnosis."""
import hashlib, json, pathlib, re, socket

assert socket.gethostname() == '118ac2a4668c'
root = pathlib.Path('/work/scale-e2e-v8')
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
base = root / 'evidence'
names = ['prepare-runtime65-r506', 'prepare-node65-r507', 'preflight-node65-r508',
         'compare-node65-compat-r509', 'diagnose-node65-schema-r510']
assert all((base / name / 'result.json').is_file() for name in names)
out = pathlib.Path('/work/evidence_node65_prep_r511')
out.mkdir(exist_ok=False)
secret = re.compile(rb'(?:password\s*=\s*[^\s,;]+|postgres(?:ql)?://[^\s/@:]+:[^\s/@]+@)', re.I)
files = {}
redacted = []
for name in names:
    for path in sorted((base / name).rglob('*')):
        if not path.is_file() or path.suffix not in ('.json', '.jsonl', '.log', '.sql', '.diff'):
            continue
        if path.suffix == '.json':
            raw = path.read_bytes()
            json.loads(raw)
        else:
            with path.open('rb') as f:
                f.seek(max(0, path.stat().st_size - 2000000))
                raw = f.read()
        if secret.search(raw):
            raw = secret.sub(b'[credential redacted]', raw)
            redacted.append(str(path.relative_to(base)))
        dest = out / path.relative_to(base)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(raw)
        files[str(path.relative_to(base))] = {'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}
(out / 'sha256.json').write_text(json.dumps({'scope': __doc__, 'directories': names,
                                            'redacted': redacted, 'files': files}, indent=2))
print(json.dumps({'files': len(files), 'bytes': sum(x['bytes'] for x in files.values()), 'output': str(out)}))
