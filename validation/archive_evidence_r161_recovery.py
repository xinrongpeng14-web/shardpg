"""Export bounded results and failure tails; never copy credentials or PGDATA."""
import hashlib,json,pathlib,re,socket
assert socket.gethostname()=='118ac2a4668c'
b=pathlib.Path('/work/scale-e2e-v8/evidence')
assert json.loads((b/'upgrade-recovery-r161/result.json').read_text())['passed']
old=json.loads((b/'business-vacu-r161/result.json').read_text())
assert old.get('error') and not any(x['sql'].startswith(('BEGIN','INSERT','UPDATE','COMMIT')) for x in old['calls'])
out=pathlib.Path('/work/evidence_r161_recovery');out.mkdir(exist_ok=False)
selected=[]
for p in sorted(b.iterdir()):
 if p.name not in ('quiesce-r161','build-r161','upgrade-recovery-r161','build-resume-r161','business-vacu-r161','verify-wait-r162'):continue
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
(out/'sha256.json').write_text(json.dumps({'source':str(b),'scope':'r161 prepare-batch component and builds passed, all original identities, committed descriptors, configuration checkpoints and known transaction outcomes survived normal restart. First acceptance failed in pre-write physical verification after statement timeout: no BEGIN or INSERT. Separate r162 bounded read-only diagnostic observed CPU pressure and replica verification retry; not a power-loss or complete lifecycle acceptance','redacted':redacted,'files':manifest},indent=2))
print(json.dumps({'files':len(manifest),'bytes':sum(v['bytes'] for v in manifest.values()),'redacted_files':len(redacted),'output':str(out)}))
