"""Cancel only the exact disposable reconciliation test, retaining evidence."""
import json,os,pathlib,signal,socket,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/reconcile-handover-r121'
r=json.loads((out/'result.json').read_text())
assert sum('differ; warning retained' in x.get('error',{}).get('message','') for x in r['calls'])>=2
found=[]
for p in pathlib.Path('/proc').iterdir():
 if not p.name.isdigit():continue
 try:args=(p/'cmdline').read_bytes().rstrip(b'\0').split(b'\0')
 except FileNotFoundError:continue
 if args==[b'python3',b'/source/validation/reconcile_handover_r121.py']:found.append(int(p.name))
assert len(found)==1,found
os.kill(found[0],signal.SIGINT)
(out/'diagnostic-cancellation.json').write_text(json.dumps({'pid':found[0],'signal':'SIGINT','scope':__doc__,'time':time.time()},indent=2))
print('cancelled only reconciliation runner',found[0])
