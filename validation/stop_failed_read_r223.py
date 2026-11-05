"""Stop only the owned r218 repeated read client after two preserved PREPARE failures.
A possible third read is interrupted and recorded as such. Do not signal any
PostgreSQL server, complete PREPARED manually, delete rows or repeat writes.
"""
import json,pathlib,signal,socket,os,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/stop-failed-read-r223';out.mkdir(exist_ok=False)
d=json.loads((root/'evidence/native-r143-resume-r218/result.json').read_text())
reads=[x for x in d['calls'] if x['sql'].startswith('SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE')]
failed=[x for x in reads if x.get('error',{}).get('code')=='08006' and 'participant prepare failed or timed out' in x['error'].get('detail','')]
assert len(failed)>=2 and not d.get('passed') and not d.get('rows_before_restart')
r={'scope':__doc__,'at':time.time(),'reads':reads,'signals':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
save()
for p in pathlib.Path('/proc').iterdir():
 if not p.name.isdigit():continue
 try:args=(p/'cmdline').read_bytes().split(b'\0')
 except (OSError,ProcessLookupError):continue
 if len(args)>=2 and args[0] in (b'python3',b'/usr/bin/python3') and args[1]==b'/source/validation/resume_native_r218.py':
  r['signals'].append({'pid':int(p.name),'command':[a.decode() for a in args if a],'signal':'SIGTERM'});save();os.kill(int(p.name),signal.SIGTERM)
assert len(r['signals'])==1,r
r['client_stop_requested']=True;save();print(json.dumps(r))
