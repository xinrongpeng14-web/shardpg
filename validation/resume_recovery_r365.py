"""Resume only the profile/service checks after r359's completed install and
recovery checks. PostgreSQL renders 120000ms as 2min; query pg_settings' value
and unit. Retain the original fixture assertion failure without reinstalling.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/upgrade-recovery-r359/result.json').read_text())
assert old['error']=='AssertionError()' and old['installed'] and old['committed_prefix_preserved']
assert all(v==['2min','3min'] for v in old['test_timeout_profile'].values())
assert all(v==[0,0,0] for v in old['retained_transaction_cleanup'].values())
assert old['original_verdicts']=={'147459':[[1,4200008]]*3,'151553':[[1,4300002]]*3,'151554':[[2,0]]*3,'151555':[[2,0]]*3}
out=root/'evidence/upgrade-recovery-r365';out.mkdir(exist_ok=False)
r={'scope':__doc__,'preceding_completed_checks':'upgrade-recovery-r359/result.json','calls':[]};cs={};ports={1:18732,2:18733,3:18734,47:18747,51:18751}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s):
 x={'node':n,'sql':s,'at':time.time()};r['calls'].append(x);save()
 try:
  c=cs.get(n)
  if c is None:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r365-recovery');c.autocommit=True;cs[n]=c
  with c.cursor() as q:q.execute(s);x['rows']=q.fetchall();return x['rows']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:x['seconds']=time.time()-x['at'];save()
try:
 r['profile']={}
 for n in ports:
  rows=sql(n,"SELECT name,setting,unit FROM pg_settings WHERE name IN ('shardpg.prepare_timeout_ms','shardpg.coordinate_timeout_ms') ORDER BY name")
  assert rows==[('shardpg.coordinate_timeout_ms','180000','ms'),('shardpg.prepare_timeout_ms','120000','ms')]
  r['profile'][n]=rows;save()
 end=time.monotonic()+1200
 while True:
  statuses={n:sql(n,"SELECT group_id,state,current_term,partdist.pg_raft_group_service_ready(group_id) FROM partdist.pg_raft_group_status() WHERE group_id IN (102012,102013) ORDER BY group_id") for n in (3,47,51)}
  r['service_recovery']=statuses;save()
  if all(sum(x[3] and x[1]=='leader' for rows in statuses.values() for x in rows if x[0]==g)==1 for g in (102012,102013)):break
  assert time.monotonic()<end,'current-term physical recovery not certified';time.sleep(5)
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:
 save()
 for c in cs.values():c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
