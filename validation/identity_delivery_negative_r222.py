"""Real SQL boundary test of r220: an unregistered original branch blocks fanout.
Use the public enlist function in a transaction that is always rolled back.
This is a negative protocol-input fixture, not a real business transaction or
proof of a concurrent membership fault. No prepared transaction is completed,
no metadata is repaired, and no durable decision is created for the fixture ID.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/install-dispatch-r220/result.json').read_text())['passed']
# Original r316 COMMIT was completed and verified by its retained continuations.
# Do not rerun the write or require the failed post-COMMIT read attempt to pass.
for name in ('business-resume-r360','migration-target-restart-r343'):
 assert json.loads((root/'evidence'/name/'result.json').read_text())['passed']
out=root/'evidence/identity-delivery-negative-r222';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]};ports={3:18734,47:18747,51:18751};cs={};tx=9000000222001

def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  c=cs.get(n)
  if c is None:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r222-enrolment-negative');c.autocommit=True;cs[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:x['seconds']=time.time()-x['at'];save()
try:
 members={n:sql(n,'SELECT partdist.pg_raft_membership_status(102013)')[0][0] for n in ports}
 leaders=[n for n,m in members.items() if m['role']=='leader'];assert len(leaders)==1
 leader=leaders[0];r['leader']=leader
 for n in ports:
  assert sql(n,'SELECT EXISTS(SELECT FROM partdist.dtx_coord_tx WHERE dtxid=%s),EXISTS(SELECT FROM partdist.dtx_outcome WHERE dtxid=%s),current_setting(\'shardpg.first_shard_coordinator\')',(tx,tx))==[(False,False,'on')]
 sql(leader,'BEGIN')
 try:
  assert sql(leader,'SELECT partdist.dtx_enlist(%s,102013,%s,%s,18799,ARRAY[102013]::bigint[])',(tx,f'shardpg_fc_{tx}_102013_1','unregistered-r222.invalid'))==[(True,)]
  try:sql(leader,'SELECT * FROM partdist.dtx_deliver_terminal(%s,102013,2,0)',(tx,))
  except psycopg2.Error as e:
   assert e.pgcode=='55000' and e.diag.message_primary=='decision identity inventory does not cover every original enrolled endpoint'
   r['missing_original_endpoint_rejected']=True;save()
  else:raise AssertionError('delivery acknowledged an omitted original enrolled endpoint')
 finally:sql(leader,'ROLLBACK')
 for n in ports:
  assert sql(n,'SELECT EXISTS(SELECT FROM partdist.dtx_coord_tx WHERE dtxid=%s),EXISTS(SELECT FROM partdist.dtx_coord_branch WHERE dtxid=%s),EXISTS(SELECT FROM partdist.dtx_outcome WHERE dtxid=%s)',(tx,tx,tx))==[(False,False,False)]
 r['rolled_back_without_decision']=True;r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:
 for c in cs.values():c.close()
 save()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
