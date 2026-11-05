"""Export actual two-business-group admission/restart evidence, including failures.
This is not source cleanup, node removal, full InstallSnapshot or power loss.
"""
import hashlib,json,pathlib,re,socket
assert socket.gethostname()=='118ac2a4668c'
root=pathlib.Path('/work/scale-e2e-v8')
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
b=root/'evidence'
r=json.loads((b/'prepare-fault-replicas-r149/result.json').read_text());assert r['passed']
assert set(r['groups'])=={'102012','102013'}
for item in r['groups'].values():
 assert item['after_restart']['stage']=='learner_ready'
 assert item['final']['state']=='final_committed'
 assert item['voting_proof']['committed_voters']==[3,47,51]
out=pathlib.Path('/work/evidence_r173_preparation');out.mkdir(exist_ok=False)
files={};redacted=[]
secret=re.compile(rb'(?:password\s*=\s*[^\s,;]+|postgres(?:ql)?://[^\s/@:]+:[^\s/@]+@)',re.I)
for directory in ('prepare-fault-replicas-r149','migration-observe-r170'):
 for p in sorted((b/directory).rglob('*')):
  if not p.is_file() or p.suffix not in ('.json','.log'):continue
  if p.suffix=='.json':raw=p.read_bytes();json.loads(raw)
  else:
   with p.open('rb') as h:h.seek(max(0,p.stat().st_size-200000));raw=h.read()
  if secret.search(raw):raw=secret.sub(b'[credential redacted]',raw);redacted.append(str(p.relative_to(b)))
  dst=out/p.relative_to(b);dst.parent.mkdir(parents=True,exist_ok=True);dst.write_bytes(raw)
  files[str(p.relative_to(b))]={'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()}
(out/'sha256.json').write_text(json.dumps({'source':str(b),'scope':__doc__,'redacted':redacted,'files':files},indent=2))
print(json.dumps({'files':len(files),'bytes':sum(x['bytes'] for x in files.values()),'output':str(out)}))
