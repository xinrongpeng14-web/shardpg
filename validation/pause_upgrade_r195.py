"""Pause only the stalled r191 verifier for the diagnosed immutable duplicate ABORT repair. Preserve every node and transaction for normal restart."""
import json,os,pathlib,signal,socket,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/pause-upgrade-r195';out.mkdir(exist_ok=False)
p=root/'evidence/upgrade-recovery-r191/result.json';raw=p.read_bytes();d=json.loads(raw)
assert d.get('installed') and not d.get('passed')
assert not any(x['sql'].startswith(('INSERT','UPDATE','DELETE')) for x in d['calls'])
assert json.loads((root/'evidence/outcome-journal-r193-r2/result.json').read_text())['finished']
(out/'original-upgrade-progress.json').write_bytes(raw)
pids=[]
for p in pathlib.Path('/proc').iterdir():
 if not p.name.isdigit():continue
 try:args=(p/'cmdline').read_bytes().split(b'\0')
 except (FileNotFoundError,PermissionError,ProcessLookupError):continue
 if args[:2]==[b'python3',b'/source/validation/upgrade_recovery_r191.py']:pids.append(int(p.name))
assert len(pids)<=1,pids
for pid in pids:os.kill(pid,signal.SIGTERM)
r={'scope':__doc__,'script_pids':pids,'at':time.time(),'original_conflict_retained':True}
(out/'result.json').write_text(json.dumps(r,indent=2));print(json.dumps(r))
