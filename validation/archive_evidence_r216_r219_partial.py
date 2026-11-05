"""Archive completed r216/r217 builds, normal quiesce and r219 address/registration recovery observation. Partial evidence only; whole r217 recovery and migration acceptance are still running."""
import hashlib,json,pathlib,re,socket
assert socket.gethostname()=='118ac2a4668c'
root=pathlib.Path('/work/scale-e2e-v8')
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
b=root/'evidence'
r=json.loads((b/'native-delivery-fault-r143/result.json').read_text());assert r.get('error') and r['client_commit_returned'] and r['prepared_crash_recovery_preserved']
assert json.loads((b/'build-r217/result.json').read_text())['passed']
assert json.loads((b/'address-recovery-r219/result.json').read_text())['finished']
out=pathlib.Path('/work/evidence_r216_r219_partial');out.mkdir(exist_ok=False)
files={};redacted=[]
secret=re.compile(rb'(?:password\s*=\s*[^\s,;]+|postgres(?:ql)?://[^\s/@:]+:[^\s/@]+@)',re.I)
for directory in ('build-r216','quiesce-r216','build-r217','address-recovery-r219'):
 for p in sorted((b/directory).rglob('*')):
  if not p.is_file() or p.suffix not in ('.json','.jsonl','.log'):continue
  if p.suffix=='.json':raw=p.read_bytes();json.loads(raw)
  else:
   with p.open('rb') as h:h.seek(max(0,p.stat().st_size-200000));raw=h.read()
  if secret.search(raw):raw=secret.sub(b'[credential redacted]',raw);redacted.append(str(p.relative_to(b)))
  dst=out/p.relative_to(b);dst.parent.mkdir(parents=True,exist_ok=True);dst.write_bytes(raw)
  files[str(p.relative_to(b))]={'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()}
(out/'sha256.json').write_text(json.dumps({'source':str(b),'scope':__doc__,'redacted':redacted,'files':files},indent=2))
print(json.dumps({'files':len(files),'bytes':sum(x['bytes'] for x in files.values()),'output':str(out)}))
