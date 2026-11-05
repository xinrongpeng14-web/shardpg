"""Stop only the owned natural-window observer after node51 has recorded the actual pending-leader rejection. Preserve both other observers as interrupted observations, not additional passes; no PostgreSQL process is signaled."""
import json,os,pathlib,signal,socket,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
b=root/'evidence/service-gate-r231'
observations={n:json.loads((b/f'node{n}.json').read_text()) for n in (3,47,51)}
assert observations[51].get('pending_leader_rejected') and observations[51].get('finished')
out=root/'evidence/stop-service-observer-r233';out.mkdir(exist_ok=False)
r={'scope':__doc__,'observations':observations,'signals':[],'at':time.time()}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
save()
for p in pathlib.Path('/proc').iterdir():
 if not p.name.isdigit():continue
 try:args=(p/'cmdline').read_bytes().split(b'\0')
 except OSError:continue
 if len(args)>1 and args[0] in (b'python3',b'/usr/bin/python3') and args[1]==b'/source/validation/observe_service_gate_r231.py':
  r['signals'].append({'pid':int(p.name),'signal':'SIGTERM','command':[s.decode() for s in args if s]});save();os.kill(int(p.name),signal.SIGTERM)
assert len(r['signals'])==1
r['client_stop_requested']=True;save();print(json.dumps({'recorded_pending_rejection_node':51,'signals':r['signals']}))
