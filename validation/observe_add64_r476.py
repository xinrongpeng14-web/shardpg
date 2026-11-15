"""Observe the original add-node request while it is in progress; no retry."""
import json,os,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/resume-admit-node64-r472/result.json').read_text());assert prior['request_started'] and prior['operation_key'].startswith('add:')
out=root/'evidence/observe-add64-r476';out.mkdir(exist_ok=False)
cmd=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py','--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres','--psql','/work/pg-install-r458-legacy/bin/psql','--timeout','90','--connect-timeout','20','operation-status','--operation-key',prior['operation_key']]
r={'scope':__doc__,'command':cmd,'started':time.time()}
try:
 with (out/'status.log').open('x') as f:p=subprocess.run(cmd,stdout=f,stderr=subprocess.STDOUT,env=dict(os.environ,PGPASSFILE=str(root/'pgpass'),PYTHONDONTWRITEBYTECODE='1'),timeout=150)
 r['returncode']=p.returncode
except BaseException as e:r['error']=repr(e);raise
finally:r['elapsed']=time.time()-r['started'];(out/'result.json').write_text(json.dumps(r,indent=2))
print(json.dumps(r))
