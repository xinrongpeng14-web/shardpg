"""Confirm the original r160 diagnostic transactions and business data, then wait for normal cleanup. No business writes are repeated."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/profile-vacu-r160-r2/result.json').read_text())
assert old['observation_complete'] and all(x['committed'] for x in old['transactions'].values())
out=root/'evidence/recover-profile-r160';out.mkdir(exist_ok=False)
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
 r['outcomes']={}
 for xid in (106499,106500):
  a=sql(3,'SELECT * FROM partdist.dtx_peek(102012,%s)',(xid,))
  b=sql(51,'SELECT * FROM partdist.dtx_peek(102012,%s)',(xid,))
  assert a==b and len(a)==1 and a[0][0]==1 and a[0][1]>0,(xid,a,b)
  r['outcomes'][xid]=a;save()
 chosen=old['chosen'];expected=sorted((i,256,old['payload_checksums'][g]) for g,i in chosen.items())
 sql(1,'BEGIN')
 r['actual']=sql(1,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id',(list(chosen.values()),))
 assert r['actual']==expected,(r['actual'],expected)
 assert sql(1,'SELECT count(*) FROM public.r29_witness_probe WHERE id=ANY(ARRAY[1590001,1590003]::bigint[])')==[(0,)]
 sql(1,'ROLLBACK')
 deadline=time.monotonic()+600
 while True:
  states={n:sql(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)") for n in ports}
  r['cleanup']=states;save()
  if all(v==[(0,0,0)] for v in states.values()):break
  assert time.monotonic()<deadline,'original transaction cleanup remains pending';time.sleep(3)
 r['passed']=True;save()
finally:
 for c in connections.values():c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
