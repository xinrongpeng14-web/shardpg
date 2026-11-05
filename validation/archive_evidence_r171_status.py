"""Archive completed operation-status evidence only; no PGDATA or credentials."""
import hashlib,json,pathlib,re,socket
assert socket.gethostname()=='118ac2a4668c'
root=pathlib.Path('/work/scale-e2e-v8')
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
source=root/'evidence/operation-status-r171'
assert json.loads((source/'result.json').read_text())['passed']
out=pathlib.Path('/work/evidence_r171_status');out.mkdir(exist_ok=False)
files={}
for p in sorted(source.iterdir()):
 if p.suffix not in ('.json','.log'):continue
 raw=p.read_bytes()
 assert not re.search(rb'(?:password\s*=\s*[^\s,;]+|postgres(?:ql)?://[^\s/@:]+:[^\s/@]+@)',raw,re.I)
 if p.suffix=='.json':json.loads(raw)
 (out/p.name).write_bytes(raw)
 files[p.name]={'sha256':hashlib.sha256(raw).hexdigest(),'bytes':len(raw)}
(out/'sha256.json').write_text(json.dumps({'source':str(source),'scope':__doc__,'files':files},indent=2))
print(json.dumps({'files':len(files),'bytes':sum(x['bytes'] for x in files.values()),'output':str(out)}))
