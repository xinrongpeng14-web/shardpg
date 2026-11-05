"""Export bounded results and failure tails; never copy credentials or PGDATA."""
import hashlib,json,pathlib,re,socket
assert socket.gethostname()=='118ac2a4668c'
b=pathlib.Path('/work/scale-e2e-v8/evidence')
assert json.loads((b/'upgrade-membership-diagnostics-r169/result.json').read_text())['passed']
out=pathlib.Path('/work/evidence_r170_first_group');out.mkdir(exist_ok=False)
selected=[]
for p in sorted(b.iterdir()):
 if p.name not in ('prepare-fault-replicas-r149','migration-observe-r170','upgrade-membership-diagnostics-r169'):continue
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
(out/'sha256.json').write_text(json.dumps({'source':str(b),'scope':'Ongoing migration snapshot: group102012 original baseline receipt and invitation preserved across source leader transfer and target normal restart. Original JOINT1186 initially durable-uncommitted, then committed and FINAL1187 committed with same UUID. Three voting replicas physically verified and original business row checked. Group102013 targets the same already-nonempty node47; first request emitted baseline at PLSN838 and returned baseline_pending. No source cleanup/shrink or comprehensive fault acceptance yet. New diagnostics installed on five active nodes with identical membership acceptance predicate; old failures retained.','redacted':redacted,'files':manifest},indent=2))
print(json.dumps({'files':len(manifest),'bytes':sum(v['bytes'] for v in manifest.values()),'redacted_files':len(redacted),'output':str(out)}))
