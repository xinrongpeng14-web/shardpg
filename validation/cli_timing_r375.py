"""CLI regression tests in the sole disposable container. These use unit
fixtures, not a cluster-admission claim. No compilation or product configuration
changes; the original real-table READ must already have returned.
"""
import json,os,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/business-resume-r360/result.json').read_text()).get('after_rollback')
out=root/'evidence/cli-timing-r375';out.mkdir(exist_ok=False)
command=['python3','-m','unittest','discover','-s','/source/pg-partdist-src/tools/shardpgctl/tests','-v']
r={'scope':__doc__,'command':command,'started':time.time()}
try:
 with (out/'tests.log').open('w') as f:
  p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1'),timeout=180)
 r['code']=p.returncode;assert p.returncode==0
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:
 r['finished']=time.time();(out/'result.json').write_text(json.dumps(r,indent=2))
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
