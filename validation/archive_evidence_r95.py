"""Export bounded results and failure tails; never copy credentials or PGDATA."""
import hashlib,json,pathlib,re,socket
assert socket.gethostname()=='118ac2a4668c'
b=pathlib.Path('/work/scale-e2e-v8/evidence');out=pathlib.Path('/work/evidence_r95');out.mkdir(exist_ok=False)
selected=[]
for p in sorted(b.iterdir()):
 if not re.search(r'r95(?:-|$|\.)',p.name):continue
 if p.is_dir():
  for f in p.rglob('*'):
   if f.is_file() and f.suffix in ('.json','.log') and not any(x.startswith('failed-files') for x in f.parts):selected.append(f)
 elif p.suffix=='.log':selected.append(p)
manifest={};redacted=[]
secret=re.compile(rb'(?:password\s*=\s*[^\s,;]+|postgres(?:ql)?://[^\s/@:]+:[^\s/@]+@)',re.I)
for p in selected:
 raw=p.read_bytes()
 if p.suffix != ".json" and len(raw)>180000:raw=raw[-180000:]
 if secret.search(raw):
  # Retain the original in the protected disposable fixture. Do not archive
  # arbitrary credentials embedded in SQL/log lines.
  raw=secret.sub(b'[credential redacted]',raw);redacted.append(str(p.relative_to(b)))
 if p.suffix == '.json':json.loads(raw)
 dst=out/p.relative_to(b);dst.parent.mkdir(parents=True,exist_ok=True);dst.write_bytes(raw)
 manifest[str(p.relative_to(b))]={'sha256':hashlib.sha256(raw).hexdigest(),'bytes':len(raw)}
(out/'sha256.json').write_text(json.dumps({'source':str(b),'scope':'complete JSON and bounded log tails r95 serialized batches, original baseline/replay/retry progress, all-voter readiness timeout, intentional test cancellation and real historical batch RPC retry (initial missing-handshake fixture failure and corrected success); original full files remain in source','redacted':redacted,'files':manifest},indent=2))
print(json.dumps({'files':len(manifest),'bytes':sum(v['bytes'] for v in manifest.values()),'redacted_files':len(redacted),'output':str(out)}))
