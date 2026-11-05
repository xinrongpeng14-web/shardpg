"""Preserve r241 real restart PASS, r243 protocol boundary PASS, r244 real read FAIL and subsequent build/diagnostic evidence; no migration closure claimed."""
import hashlib,json,pathlib,re,socket
assert socket.gethostname()=='118ac2a4668c'
root=pathlib.Path('/work/scale-e2e-v8')
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
b=root/'evidence'
assert json.loads((b/'upgrade-recovery-r241/result.json').read_text())['passed']
assert json.loads((b/'native-r143-resume-r244/result.json').read_text()).get('error')
out=pathlib.Path('/work/evidence_r239_r251');out.mkdir(exist_ok=False)
files={};redacted=[]
secret=re.compile(rb'(?:password\s*=\s*[^\s,;]+|postgres(?:ql)?://[^\s/@:]+:[^\s/@]+@)',re.I)
directories=[p for p in b.iterdir() if p.is_dir() and re.search(r'-r(239|240|241|242|243|244|245|246|247|249|250|251)$',p.name)]
for directory in sorted(directories):
 for p in sorted(directory.rglob('*')):
  if not p.is_file() or p.suffix not in ('.json','.jsonl','.log'):continue
  if p.suffix=='.json':raw=p.read_bytes();json.loads(raw)
  else:
   with p.open('rb') as f:f.seek(max(0,p.stat().st_size-2000000));raw=f.read()
  if secret.search(raw):raw=secret.sub(b'[credential redacted]',raw);redacted.append(str(p.relative_to(b)))
  dst=out/p.relative_to(b);dst.parent.mkdir(parents=True,exist_ok=True);dst.write_bytes(raw)
  files[str(p.relative_to(b))]={'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()}
(out/'sha256.json').write_text(json.dumps({'scope':__doc__,'directories':[p.name for p in directories],'redacted':redacted,'files':files},indent=2))
print(json.dumps({'files':len(files),'bytes':sum(x['bytes'] for x in files.values()),'output':str(out)}))
