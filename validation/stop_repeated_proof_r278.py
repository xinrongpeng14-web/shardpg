"""Stop only the task's r270 Python reader after a deterministic framing
failure is diagnosed and its replacement compiled. No PostgreSQL signal,
business retry or mutation of the original result. Preserve failure evidence.
"""
import json,os,pathlib,signal,socket,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
b=root/'evidence'
assert json.loads((b/'build-r273/result.json').read_text())['passed']
original=b/'original-image-recovery-r270/result.json'
s=json.loads(original.read_text())
assert s['same_request_no_duplicate_terminal'] and not s['images']
failures=[x for x in s['calls'] if x.get('error',{}).get('message')=='image preflight found incomplete or changed physical history']
assert len(failures)>=20
out=b/'stop-repeated-proof-r278';out.mkdir(exist_ok=False)
(out/'original-result-at-stop.json').write_bytes(original.read_bytes())
r={'scope':__doc__,'at':time.time(),'repeated_failure_count':len(failures),'target_pids':[]}
for p in pathlib.Path('/proc').iterdir():
 if not p.name.isdigit():continue
 try:argv=(p/'cmdline').read_bytes().split(b'\0')
 except (FileNotFoundError,ProcessLookupError):continue
 if argv[:2]==[b'python3',b'/source/validation/recover_original_images_r270.py']:
  r['target_pids'].append(int(p.name))
assert len(r['target_pids'])<=1
for n in (3,47,51):
 p=root/f'node{n}/server.log'
 with p.open('rb') as f:
  f.seek(max(0,p.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(f.read())
for pid in r['target_pids']:os.kill(pid,signal.SIGTERM)
r['stopped_task_reader_only']=True
(out/'result.json').write_text(json.dumps(r,indent=2))
print(json.dumps(r))
