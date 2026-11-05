"""Read the actual coordinator using the delivered CLI probe and validate its
numeric preparation profile. No password/connection information is exported.
This verifies the SQL/probe, not yet fresh-node preparation or voting admission.
"""
import importlib.util,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/cli-timing-r375/result.json').read_text())['passed']
assert json.loads((root/'evidence/business-resume-r360/result.json').read_text())['passed']
out=root/'evidence/cli-timing-probe-r376';out.mkdir(exist_ok=False)
spec=importlib.util.spec_from_file_location('cli','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py');cli=importlib.util.module_from_spec(spec);spec.loader.exec_module(cli)
r={'scope':__doc__,'started':time.time()};c=None
try:
 c=psycopg2.connect(host='127.0.0.1',port=18732,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r376-preparation-profile');c.autocommit=True
 with c.cursor() as q:q.execute(cli.BASE_PROBE);info=json.loads(q.fetchone()[0])
 r['profile']=cli.preparation_timeouts(info,'actual coordinator');assert r['profile']['shardpg.prepare_timeout_ms']==120000
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:
 if c:c.close()
 r['finished']=time.time();(out/'result.json').write_text(json.dumps(r,indent=2))
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
