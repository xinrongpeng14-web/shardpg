"""Capture original VACU 102401 after COMMIT returned outcome unknown.
Read original state and decisions; do not reinsert, commit/abort prepared,
reset cursors, clear warnings, or change membership to obtain a result.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/business-vacu-r151/result.json').read_text())
assert not old.get('committed') and old.get('error') and not old.get('passed')
assert 'VACU transaction 102401' in old['error']
out=root/'evidence/recover-business-r151-r159-r3';out.mkdir(exist_ok=False)
r={'scope':__doc__,'driver_pid':old['driver_pid'],'calls':[],'nodes':{}}
ports={1:18732,3:18734,51:18751};connections={}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save()
 try:
  c=connections.get(n)
  if c is None or c.closed:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),
    connect_timeout=20,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r159-original-outcome-observer')
   c.autocommit=True;connections[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary or str(e),'detail':e.diag.message_detail};return None
 finally:item['seconds']=time.time()-item['at'];save()
try:
 for n in (3,51):assert sql(n,'SELECT * FROM partdist.dtx_peek(102012,102401)')==[(1,3100003)]
 chosen=old['chosen'];expected=sorted((i,256,old['payload_checksums'][g]) for g,i in chosen.items())
 verified=json.loads((root/'evidence/recover-business-r151-r159-r2/result.json').read_text())
 r['actual']=verified['actual'];assert [list(x) for x in expected]==r['actual']
 r['data_verified_in']='recover-business-r151-r159-r2'
 deadline=time.monotonic()+600
 while True:
  states={n:sql(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)") for n in ports}
  r['cleanup']=states;save()
  if all(v==[(0,0,0)] for v in states.values()):break
  assert time.monotonic()<deadline,'original transaction cleanup remains pending';time.sleep(3)
 r['prior_autocommit_read_also_failed']=json.loads((root/'evidence/recover-business-r151-r159/result.json').read_text())['calls'][-1]['error'];r['original_transaction_committed']=True;r['original_timestamp']=3100003;r['passed']=True;save()
finally:
 for c in connections.values():c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
