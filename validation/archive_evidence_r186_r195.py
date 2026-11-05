"""Archive r186 recovery PASS, r187 read failure, r189 SQL syntax failure, r191 controlled pause, original duplicate-ABORT evidence and r195 build. No normal migration closure is claimed."""
import hashlib,json,pathlib,re,socket
assert socket.gethostname()=='118ac2a4668c'
root=pathlib.Path('/work/scale-e2e-v8')
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
b=root/'evidence'
r=json.loads((b/'native-delivery-fault-r143/result.json').read_text());assert r.get('error') and r['client_commit_returned'] and r['prepared_crash_recovery_preserved']
out=pathlib.Path('/work/evidence_r186_r195_recovery');out.mkdir(exist_ok=False)
files={};redacted=[]
secret=re.compile(rb'(?:password\s*=\s*[^\s,;]+|postgres(?:ql)?://[^\s/@:]+:[^\s/@]+@)',re.I)
for directory in ('upgrade-recovery-r186', 'continue-r187', 'native-r143-resume-r187', 'pause-native-read-r189', 'quiesce-r189', 'build-r189', 'continue-r190', 'upgrade-recovery-r189', 'continue-r191', 'upgrade-recovery-r191', 'read-failure-r189', 'outcome-conflict-r192', 'outcome-journal-r193', 'outcome-journal-r193-r2', 'pause-upgrade-r195', 'quiesce-r195', 'continue-r196', 'build-r195'):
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
