"""Retry the public original-GID recovery entrypoint on retained node51 branches.
No manual COMMIT/ROLLBACK PREPARED, data rewrite, metadata patch or new business request.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r205/result.json').read_text())['installed']
out=root/'evidence/native-retry-r208';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]}
c=psycopg2.connect(host='127.0.0.1',port=18751,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=240000 -c lock_timeout=2000',application_name='r208-public-recovery');c.autocommit=True
try:
 for label,s in (('before','SELECT gid,transaction::text FROM pg_prepared_xacts ORDER BY gid'),('recover','SELECT partdist.dtx_recover_prepared(0)'),('after','SELECT gid,transaction::text FROM pg_prepared_xacts ORDER BY gid')):
  x={'label':label,'sql':s,'at':time.time()};r['calls'].append(x);(out/'result.json').write_text(json.dumps(r,indent=2))
  try:
   with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
  except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'context':e.diag.context}
  x['seconds']=time.time()-x['at'];(out/'result.json').write_text(json.dumps(r,indent=2))
finally:c.close()
r['finished']=True;(out/'result.json').write_text(json.dumps(r,indent=2));print(json.dumps(r))
