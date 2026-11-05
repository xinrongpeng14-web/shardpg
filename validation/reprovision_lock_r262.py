"""Actual SQL recovery serialization: same group, distinct group, cancellation,
transaction rollback and client backend termination. No replica is provisioned;
absent test group ids return not_leader after the production lock boundary.
"""
import concurrent.futures,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/reprovision-lock-r262';out.mkdir(exist_ok=False)
r={'scope':__doc__,'cases':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def connect(name):
 c=psycopg2.connect(host='127.0.0.1',port=18747,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=45000',application_name=name);c.autocommit=True;return c
def sql(c,s,args=()):
 with c.cursor() as q:q.execute(s,args) if args else q.execute(s);return q.fetchall() if q.description else None
c=None;holder=None
try:
 end=time.monotonic()+2400
 while True:
  p=json.loads((root/'evidence/postbaseline-images-r261/result.json').read_text()) if (root/'evidence/postbaseline-images-r261/result.json').exists() else {}
  if p.get('passed') or p.get('error'):break
  assert time.monotonic()<end;time.sleep(5)
 assert json.loads((root/'evidence/upgrade-recovery-r259/result.json').read_text())['passed']
 c=connect('r262-lock-observer')
 assert sql(c,'SELECT group_id FROM partdist.pg_raft_group_status() WHERE group_id IN (991001,991002)')==[]
 for action in ('normal_completion','cancel','terminate'):
  holder=connect('r262-lock-holder');pid=sql(holder,'SELECT pg_backend_pid()')[0][0]
  sql(holder,"SET shardpg.test_reprovision_pause_ms=10000")
  def hold():
   try:return {'rows':sql(holder,'SELECT partdist.reprovision_demoted(991001,0)')}
   except psycopg2.Error as e:return {'code':e.pgcode,'message':e.diag.message_primary}
  with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
   task=pool.submit(hold);end=time.monotonic()+30
   while not sql(c,"SELECT 1 FROM pg_locks WHERE pid=%s AND locktype='advisory' AND classid=0 AND objid=991001 AND objsubid=21330 AND granted",(pid,)):
    assert time.monotonic()<end and not task.done();time.sleep(.05)
   t=time.monotonic();same=sql(c,'SELECT partdist.reprovision_demoted(991001,51)')[0][0];elapsed=time.monotonic()-t
   assert same.startswith('retry: another recovery attempt'),same
   different=sql(c,'SELECT partdist.reprovision_demoted(991002,0)')[0][0];assert different=='not_leader'
   if action=='cancel':assert sql(c,'SELECT pg_cancel_backend(%s)',(pid,))==[(True,)]
   elif action=='terminate':assert sql(c,'SELECT pg_terminate_backend(%s)',(pid,))==[(True,)]
   result=task.result(timeout=45)
   if action=='normal_completion':assert result.get('rows')==[('not_leader',)],result
   elif action=='cancel':assert result.get('code')=='57014',result
   else:assert result.get('code') in (None,'57P01'),result
  holder.close();holder=None
  assert sql(c,"SELECT 1 FROM pg_locks WHERE pid=%s AND locktype='advisory' AND objsubid=21330",(pid,))==[]
  retry=sql(c,'SELECT partdist.reprovision_demoted(991001,0)');assert retry==[('not_leader',)]
  r['cases'].append({'action':action,'pid':pid,'same_group':same,'seconds':elapsed,'different_group':different,'holder_result':result,'retry':retry});save()
 sql(c,'BEGIN')
 try:
  sql(c,'SELECT partdist.reprovision_demoted(991001,0)');raise AssertionError('explicit transaction accepted')
 except psycopg2.Error as e:assert e.pgcode=='25001';r['transaction_rejected']=e.pgcode
 finally:sql(c,'ROLLBACK')
 assert sql(c,'SELECT partdist.reprovision_demoted(991001,0)')==[('not_leader',)]
 assert sql(c,"SHOW shardpg.test_reprovision_pause_ms")==[('0',)]
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:
 if holder:holder.close()
 if c:c.close()
 save()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
