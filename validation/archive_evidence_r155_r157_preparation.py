"""Export bounded results and failure tails; never copy credentials or PGDATA."""
import hashlib,json,pathlib,re,socket
assert socket.gethostname()=='118ac2a4668c'
b=pathlib.Path('/work/scale-e2e-v8/evidence')
assert json.loads((b/'build-r157/result.json').read_text())['passed']
assert json.loads((b/'abort-metadata-recovery-r156-r2/result.json').read_text())['observation_fence_retained']
out=pathlib.Path('/work/evidence_r155_r157_preparation');out.mkdir(exist_ok=False)
selected=[]
for p in sorted(b.iterdir()):
 if p.name not in ('upgrade-recovery-r155','observation-lock-r155','observation-lock-r155-r2','quiesce-r156','build-r156','build-r156-final','upgrade-recovery-r156','abort-metadata-recovery-r156','abort-metadata-recovery-r156-r2','continue-r156','continue-r156-r2','reused-session-membership-r156.json','journal-lock-failure-r157','quiesce-r157','build-r157'):continue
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
(out/'sha256.json').write_text(json.dumps({'source':str(b),'scope':'r155/r156 restart passed; original metadata repair blocked by real manifest lock EAGAIN misclassified as permanent hardstate failure; failed tests and cancellation retained before proposal/injection; r157 production lock retry and error distinction built/component tested, live verification pending; not power loss','redacted':redacted,'files':manifest},indent=2))
print(json.dumps({'files':len(manifest),'bytes':sum(v['bytes'] for v in manifest.values()),'redacted_files':len(redacted),'output':str(out)}))
