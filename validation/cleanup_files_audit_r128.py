"""Check actual source relation files after committed cleanup and normal restart.
Use the retained locmap to cover heap, indexes and TOAST; no file deletion.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/cleanup-business-migration-r128-resume/result.json').read_text());assert prior['passed']
out=root/'evidence/cleanup-files-audit-r128';out.mkdir(exist_ok=False)
r={'scope':__doc__,'files':[]}
c=psycopg2.connect(host='127.0.0.1',port=18749,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=30000',application_name='r128-cleanup-files-audit');c.autocommit=True
try:
 with c.cursor() as q:
  q.execute('SELECT partdist.replay_mapping_status(%s::oid)',(prior['source_oid'],));r['mapping']=q.fetchone()[0]
 assert r['mapping']['state']=='present' and r['mapping']['durable_verified']
 for m in r['mapping']['fileset']:
  assert m['local_spc']==1663 and m['local_db']==5,'fixture tablespace changed; do not guess a path'
  rel=str(m['local_relnum']);directory=root/'node49/base/5'
  present=[p.name for p in directory.iterdir() if p.name==rel or p.name.startswith((rel+'.',rel+'_'))]
  r['files'].append({'role':m['role'],'ordinal':m['ord'],'relfilenode':rel,'remaining':present})
  assert not present,'committed DROP left a source physical relation file'
 r['retired_marker_present']=(root/f"node49/pg_parwal/{prior['source_oid']}/retired_storage").is_file()
 assert r['retired_marker_present'] and r['files']
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:c.close();(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
print(json.dumps({'passed':True,'evidence':str(out),'relations_checked':len(r['files'])}))
