"""Export bounded results and failure tails; never copy credentials or PGDATA."""
import hashlib,json,pathlib,re,socket
assert socket.gethostname()=='118ac2a4668c'
b=pathlib.Path('/work/scale-e2e-v8/evidence');assert json.loads((b/'upgrade-membership-r145/result.json').read_text())['passed'];assert json.loads((b/'business-vacu-r145/result.json').read_text()).get('error');assert json.loads((b/'dispatch-recovery-r146/result.json').read_text()).get('error');out=pathlib.Path('/work/evidence_r145_r146');out.mkdir(exist_ok=False)
selected=[]
for p in sorted(b.iterdir()):
 if p.name not in ('quiesce-r145', 'profile-identity-r145', 'build-r145', 'upgrade-membership-r145', 'business-vacu-r145', 'continue-r145-resume', 'profile-runtime-r145', 'profile-membership-r145', 'profile-primary-r146', 'observe-business-r146', 'observe-business-r145-r146', 'dispatch-recovery-r146'):continue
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
(out/'sha256.json').write_text(json.dumps({'source':str(b),'scope':'r145 normal recovery passed; real VACU 94209 COMMIT unknown, canonical ABORT on both coordinator replicas; SQL scheduling installed in r146, original registration/route cleaned; subsequent read transaction 94210 timed out; native delivery fault not injected; optional debugger attach rejected by container, no host settings changed','redacted':redacted,'files':manifest},indent=2))
print(json.dumps({'files':len(manifest),'bytes':sum(v['bytes'] for v in manifest.values()),'redacted_files':len(redacted),'output':str(out)}))
