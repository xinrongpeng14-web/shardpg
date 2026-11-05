"""Archive r210 recovery and r214 scheduling plus the original r215 stale-address failure evidence. No complete migration closure claimed."""
import hashlib,json,pathlib,re,socket,time
assert socket.gethostname()=='118ac2a4668c'
root=pathlib.Path('/work/scale-e2e-v8')
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
b=root/'evidence'
r=json.loads((b/'native-delivery-fault-r143/result.json').read_text());assert r.get('error') and r['client_commit_returned'] and r['prepared_crash_recovery_preserved']
deadline=time.monotonic()+1800
while True:
 prior=json.loads((b/'continue-r211/result.json').read_text())
 if prior.get('error') or prior.get('passed'):break
 assert time.monotonic()<deadline;time.sleep(5)
assert json.loads((b/'address-diagnosis-r215/result.json').read_text())['finished']
out=pathlib.Path('/work/evidence_r210_r215_recovery');out.mkdir(exist_ok=False)
files={};redacted=[]
secret=re.compile(rb'(?:password\s*=\s*[^\s,;]+|postgres(?:ql)?://[^\s/@:]+:[^\s/@]+@)',re.I)
for directory in ('quiesce-r210','build-r210','upgrade-recovery-r210','continue-r211','waits-r212','dispatch-original-r213','install-dispatch-r214','address-diagnosis-r215'):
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
