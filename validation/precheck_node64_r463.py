"""Run the product add-node precheck only; no admission request is sent."""
import json,os,pathlib,socket,subprocess,time
root=pathlib.Path('/work/scale-e2e-v8')
assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/prepare-node64-r459/result.json').read_text())['passed']
assert json.loads((root/'evidence/diff-newnode-sql-r461/result.json').read_text())['complete']
out=root/'evidence/precheck-node64-r463';out.mkdir(exist_ok=False)
cmd=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py','--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres','--psql','/work/pg-install-r458-legacy/bin/psql','--timeout','600','--connect-timeout','30','add-node','--host','127.0.0.1','--port','18764','--node-name','edge64-legacy','--check']
r={'scope':__doc__,'command':cmd,'known_sql_difference':'r461 recorded and not yet resolved','started':time.time()}
def save(): (out/'result.json').write_text(json.dumps(r,indent=2,ensure_ascii=False))
save()
try:
 with (out/'precheck.log').open('x') as f:
  p=subprocess.run(cmd,stdout=f,stderr=subprocess.STDOUT,env=dict(os.environ,PGPASSFILE=str(root/'pgpass'),PYTHONDONTWRITEBYTECODE='1'),timeout=900)
 r['returncode']=p.returncode;r['passed']=p.returncode==0
except BaseException as e:r['error']=repr(e);raise
finally:r['elapsed_seconds']=time.time()-r['started'];save()
print(json.dumps({'returncode':r['returncode'],'passed':r['passed'],'evidence':str(out)}))
