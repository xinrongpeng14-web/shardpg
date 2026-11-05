"""Export bounded results and failure tails; never copy credentials or PGDATA."""
import hashlib,json,pathlib,re,socket
assert socket.gethostname()=='118ac2a4668c'
b=pathlib.Path('/work/scale-e2e-v8/evidence');assert json.loads((b/'fresh-extension-r142-resume/result.json').read_text())['passed'];assert json.loads((b/'upgrade-recovery-r144/result.json').read_text()).get('error')=='KeyboardInterrupt()';out=pathlib.Path('/work/evidence_r142_r144');out.mkdir(exist_ok=False)
selected=[]
for p in sorted(b.iterdir()):
 if p.name not in ('build-r141', 'build-r142', 'quiesce-r142', 'upgrade-delivery-r142', 'fresh-extension-r142-resume', 'business-vacu-r142', 'business-vacu-r142-r2', 'continue-r142', 'continue-r142-r2', 'continue-r143', 'build-r144', 'quiesce-r144', 'upgrade-recovery-r144', 'continue-r145', 'business-route-observation-r142.json', 'route-lock-observation-r142.json', 'demotion-observation-r145.json', 'control-lag-observation-r145.json'):continue
 if p.is_dir():
  for f in p.rglob('*'):
   if f.is_file() and f.suffix in ('.json','.jsonl','.log') and not any(x.startswith('failed-files') for x in f.parts):selected.append(f)
 elif p.suffix in ('.json','.log'):selected.append(p)
manifest={};redacted=[]
secret=re.compile(rb'(?:password\s*=\s*[^\s,;]+|postgres(?:ql)?://[^\s/@:]+:[^\s/@]+@)',re.I)
for p in selected:
 if p.suffix in ('.json','.jsonl'):raw=p.read_bytes()
 else:
  with p.open('rb') as h:h.seek(max(0,p.stat().st_size-180000));raw=h.read()
 if secret.search(raw):
  # Retain the original in the protected disposable fixture. Do not archive
  # arbitrary credentials embedded in SQL/log lines.
  raw=secret.sub(b'[credential redacted]',raw);redacted.append(str(p.relative_to(b)))
 if p.suffix == '.json':json.loads(raw)
 dst=out/p.relative_to(b);dst.parent.mkdir(parents=True,exist_ok=True);dst.write_bytes(raw)
 manifest[str(p.relative_to(b))]={'sha256':hashlib.sha256(raw).hexdigest(),'bytes':len(raw)}
(out/'sha256.json').write_text(json.dumps({'source':str(b),'scope':'r142 fresh database installation passed; business readiness failures before writes; r144 recovery observer explicitly cancelled before final identity verification; no native delivery fault injection yet','redacted':redacted,'files':manifest},indent=2))
print(json.dumps({'files':len(manifest),'bytes':sum(v['bytes'] for v in manifest.values()),'redacted_files':len(redacted),'output':str(out)}))
