"""Pause only our repeatedly failing read-verification script before private binary repair.
No business write is retried or rolled back manually. Preserve all original
results and any read-only VACU prepared transactions for ordinary recovery.
"""
import json,os,pathlib,signal,socket,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/pause-native-read-r186';out.mkdir(exist_ok=False)
old=root/'evidence/native-r143-resume-r181/result.json';raw=old.read_bytes();r=json.loads(raw)
assert not r.get('passed') and not r.get('commands')
assert sum('error' in x for x in r['calls'])>=3
assert not any(x['sql'].startswith(('BEGIN','INSERT','UPDATE','DELETE')) for x in r['calls'])
(out/'original-read-progress.json').write_bytes(raw)
pids=[]
for p in pathlib.Path('/proc').iterdir():
 if not p.name.isdigit():continue
 try:args=(p/'cmdline').read_bytes().split(b'\0')
 except (FileNotFoundError,PermissionError,ProcessLookupError):continue
 if args[:2]==[b'python3',b'/source/validation/resume_native_r181.py']:pids.append(int(p.name))
assert len(pids)<=1,pids
for pid in pids:os.kill(pid,signal.SIGTERM)
x={'scope':__doc__,'script_pids':pids,'at':time.time(),'first_read_failures_retained':True}
(out/'result.json').write_text(json.dumps(x,indent=2));print(json.dumps(x))
