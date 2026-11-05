"""Retry public VACU delivery for the two retained former-coordinator registrations.
No new transaction identity, manual metadata deletion or native completion.
The existing dispatcher verifies original committed decisions and every endpoint
before its own route/registration cleanup.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r210/result.json').read_text())['installed']
out=root/'evidence/dispatch-original-r213';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
c=psycopg2.connect(host='127.0.0.1',port=18747,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=240000 -c lock_timeout=2000',application_name='r213-public-dispatch');c.autocommit=True
try:
 for label,s in (('before','SELECT dtxid,coord_gsid,phase FROM partdist.dtx_coord_tx ORDER BY dtxid'),('dispatch','SELECT partdist.dtx_dispatch()'),('after','SELECT dtxid,coord_gsid,phase FROM partdist.dtx_coord_tx ORDER BY dtxid')):
  x={'label':label,'sql':s,'at':time.time()};r['calls'].append(x);save()
  try:
   with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
  except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'context':e.diag.context}
  x['seconds']=time.time()-x['at'];save();print(label,x.get('rows',x.get('error')),flush=True)
finally:c.close()
r['finished']=True;save()
