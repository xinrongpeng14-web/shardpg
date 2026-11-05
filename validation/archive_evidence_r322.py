"""Preserve coherent catalog build and original-directory recovery PASS,
all-three images/local recovery PASS, first unknown peer reply and partial
proof-bearing archival, separate branch-lock build, scheduling change and
actual lock observations. Full closure has not passed.
"""
import hashlib,json,pathlib,re,socket
assert socket.gethostname()=='118ac2a4668c'
root=pathlib.Path('/work/scale-e2e-v8')
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
b=root/'evidence'
assert json.loads((b/'upgrade-recovery-r307/result.json').read_text())['passed']
assert json.loads((b/'continue-recovery-r309/result.json').read_text()).get('error')
out=pathlib.Path('/work/evidence_r305_r319');out.mkdir(exist_ok=False)
files={};redacted=[]
secret=re.compile(rb'(?:password\s*=\s*[^\s,;]+|postgres(?:ql)?://[^\s/@:]+:[^\s/@]+@)',re.I)
directories=[p for p in b.iterdir() if p.is_dir() and re.search(r'-r(305|306|307|308|309|314|315|317|319)$',p.name)]
for directory in sorted(directories):
 for p in sorted(directory.rglob('*')):
  if not p.is_file() or p.suffix not in ('.json','.jsonl','.log','.c'):continue
  if p.suffix=='.json':raw=p.read_bytes();json.loads(raw)
  else:
   with p.open('rb') as f:f.seek(max(0,p.stat().st_size-2000000));raw=f.read()
  if secret.search(raw):raw=secret.sub(b'[credential redacted]',raw);redacted.append(str(p.relative_to(b)))
  dst=out/p.relative_to(b);dst.parent.mkdir(parents=True,exist_ok=True);dst.write_bytes(raw)
  files[str(p.relative_to(b))]={'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()}
(out/'sha256.json').write_text(json.dumps({'scope':__doc__,'directories':[p.name for p in directories],'redacted':redacted,'files':files},indent=2))
print(json.dumps({'files':len(files),'bytes':sum(x['bytes'] for x in files.values()),'output':str(out)}))
