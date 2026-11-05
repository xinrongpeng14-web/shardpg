"""Confirm the original r161 COMMIT and subsequent read failure and business data, then wait for normal cleanup. No business writes are repeated."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/business-vacu-r161-r2/result.json').read_text())
assert old['committed'] and old.get('error') and not old.get('passed')
assert old['calls'][-1]['error']['code']=='40001'
observed=json.loads((root/'evidence/observe-business-r161-r162/result.json').read_text())
assert observed['observation_complete']
out=root/'evidence/business-vacu-r161-resume';out.mkdir(exist_ok=False)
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
    connect_timeout=20,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r162-original-business-resume')
   c.autocommit=True;connections[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall() if q.description else None;return item['result']
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary or str(e),'detail':e.diag.message_detail};return None
 finally:item['seconds']=time.time()-item['at'];save()
try:
 r['outcomes']={}
 for xid in (110593,):
  a=sql(3,'SELECT * FROM partdist.dtx_peek(102012,%s)',(xid,))
  b=sql(51,'SELECT * FROM partdist.dtx_peek(102012,%s)',(xid,))
  assert a==b and len(a)==1 and a[0][0]==1 and a[0][1]>0,(xid,a,b)
  r['outcomes'][xid]=a;save()
 chosen=old['chosen'];expected=sorted((i,256,old['payload_checksums'][g]) for g,i in chosen.items())
 deadline=time.monotonic()+300
 while True:
  sql(1,'BEGIN')
  r['actual']=sql(1,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id',(list(chosen.values()),))
  if r['actual'] is not None:break
  failure=r['calls'][-1].get('error',{})
  sql(1,'ROLLBACK')
  assert failure.get('code')=='40001' and time.monotonic()<deadline,failure
  time.sleep(3)
 assert r['actual']==expected,(r['actual'],expected)
 assert sql(1,'SELECT count(*) FROM public.r29_witness_probe WHERE id=ANY(ARRAY[1590001,1590003]::bigint[])')==[(0,)]
 sql(1,'ROLLBACK')
 r['chosen']=old['chosen'];r['payload_checksums']=old['payload_checksums'];r['after_commit']=r['actual']
 r['original_commit_returned']=True;r['original_transaction']=110593;save()
 assert sql(1,'BEGIN') is None and not r['calls'][-1].get('error')
 for i in chosen.values():
  sql(1,"UPDATE public.r29_witness_probe SET payload='rolled-back-r162' WHERE id=%s",(i,))
  assert not r['calls'][-1].get('error')
 sql(1,'ROLLBACK');assert not r['calls'][-1].get('error');r['rolled_back']=True;save()
 sql(1,'BEGIN')
 r['after_rollback']=sql(1,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id',(list(chosen.values()),))
 assert r['after_rollback']==expected
 sql(1,'ROLLBACK')
 deadline=time.monotonic()+600
 while True:
  states={n:sql(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)") for n in ports}
  r['cleanup']=states;save()
  if all(v==[(0,0,0)] for v in states.values()):break
  assert time.monotonic()<deadline,'original transaction cleanup remains pending';time.sleep(3)
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save();raise
finally:
 for c in connections.values():c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
