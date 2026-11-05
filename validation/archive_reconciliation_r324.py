"""Preserve actual proof-bearing warning archives before any source cleanup.
Read-only copy; records are not manufactured or removed from their originals.
"""
import hashlib,json,pathlib,socket
assert socket.gethostname()=='118ac2a4668c'
root=pathlib.Path('/work/scale-e2e-v8');assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/reconciliation-resume-r320/result.json').read_text())['passed']
out=pathlib.Path('/work/evidence_reconciled_r324');out.mkdir(exist_ok=False)
manifest={'scope':__doc__,'files':{},'proofs':{}}
for node,oid in ((3,26233),(47,27054),(51,18496)):
 directory=root/f'node{node}/pg_parwal/{oid}'
 assert not (directory/'diverged').exists()
 warnings=sorted(directory.glob('reconciled_*.warning'));assert warnings
 current_verified=False
 for warning in warnings:
  proof=warning.with_name(warning.name+'.json');j=json.loads(proof.read_text())
  mode=j.get('mode')
  if mode is None:
   assert j['local']['log_images']['format']=='retained_full_images_v1'
   mode='legacy_retained_full_images_v1'
  assert mode in ('retained_full_images_v2','verified_clean_follower_v1','legacy_retained_full_images_v1')
  assert j['local']['recovery']['group_id']==102013
  voters=[j['local']['recovery']['local_node']]+[p['recovery']['local_node'] for p in j['peers']]
  assert sorted(voters)==j['local']['recovery']['committed_voters']
  if mode!='legacy_retained_full_images_v1' and sorted(voters)==[3,47,51] and j['local']['recovery']['physical_plsn']>=1171:current_verified=True
  assert j['local']['recovery']['local_recovery_verified']
  for peer in j['peers']:
   assert peer['recovery']['local_recovery_verified']
   assert peer['recovery']['verified_commit_index']==j['local']['recovery']['verified_commit_index']
   assert peer['fingerprint']==j['local']['fingerprint']
  manifest['proofs'][str(warning.relative_to(root))]={
   'mode':mode,'term':j['local']['recovery']['current_term'],
   'commit_index':j['local']['recovery']['verified_commit_index'],
   'physical_plsn':j['local']['recovery']['physical_plsn'],
   'voters':[j['local']['recovery']['local_node']]+[p['recovery']['local_node'] for p in j['peers']]}
  for source in (warning,proof):
   name=str(source.relative_to(root));data=source.read_bytes();target=out/name;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(data)
   manifest['files'][name]={'bytes':len(data),'sha256':hashlib.sha256(data).hexdigest()}
 assert current_verified,('missing current proof-bearing archive',node)
source=root/'evidence/reconciliation-resume-r320/result.json';name=str(source.relative_to(root));data=source.read_bytes();target=out/name;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(data)
manifest['files'][name]={'bytes':len(data),'sha256':hashlib.sha256(data).hexdigest()}
(out/'sha256.json').write_text(json.dumps(manifest,indent=2))
print(json.dumps({'output':str(out),'files':len(manifest['files']),'proofs':len(manifest['proofs'])}))
