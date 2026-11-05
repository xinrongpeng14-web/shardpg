"""Pause only this task's r201 pipeline and r200 verifier to install diagnosed metadata-touch fix. No business write has been started by this pipeline."""
import json,os,pathlib,signal,socket,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/pause-upgrade-r205';out.mkdir(exist_ok=False)
assert json.loads((root/'evidence/readonly-verifier-r204/result.json').read_text())['finished']
assert not (root/'evidence/business-quorum-r153').exists()
p=root/'evidence/upgrade-recovery-r200/result.json';raw=p.read_bytes();d=json.loads(raw)
assert d.get('installed') and not d.get('passed')
(out/'original-upgrade-progress.json').write_bytes(raw)
r={'scope':__doc__,'scripts':[],'at':time.time()}
for script in ('continue_r201','upgrade_recovery_r200'):
 pids=[]
 for p in pathlib.Path('/proc').iterdir():
  if not p.name.isdigit():continue
  try:args=(p/'cmdline').read_bytes().split(b'\0')
  except (FileNotFoundError,PermissionError,ProcessLookupError):continue
  if args[:2]==[b'python3',('/source/validation/'+script+'.py').encode()]:pids.append(int(p.name))
 assert len(pids)<=1,pids
 for pid in pids:os.kill(pid,signal.SIGTERM)
 r['scripts'].append({'script':script,'pids':pids})
r['original_histories_retained']=True
(out/'result.json').write_text(json.dumps(r,indent=2));print(json.dumps(r))
