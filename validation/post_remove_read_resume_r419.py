"""Continue original committed r412 transaction without repeating its write.
Confirm original outcome, read original keys, and validate a new rollback.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/finish-migrations-resume-r395/result.json').read_text())
removed=json.loads((root/'evidence/finish-remove-only-r405/result.json').read_text())
original=json.loads((root/'evidence/post-remove-business-resume-r412/result.json').read_text())
assert removed['passed'] and original.get('error') and original['post_move_business'].get('commit_returned')
assert not original['post_move_business'].get('rollback_returned')
out=root/'evidence/post-remove-read-resume-r419';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'before_business':{int(g):[tuple(row) for row in rows] for g,rows in prior['before_business'].items()},'retained_data_history':prior['retained_data_history'],'seal':removed['source_seal'],'original_dtxid':155652,'chosen':{int(g):v for g,v in original['post_move_business']['chosen'].items()},'expected':[tuple(x) for x in original['post_move_business']['expected']]}
ports={1:18732,2:18733,3:18734,47:18747,51:18751};conns={}

def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')


def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  c=conns.get(n)
  if c is None or c.closed:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=30,options='-c statement_timeout=300000 -c lock_timeout=2000 -c citus.override_table_visibility=false',application_name='r154-migration-closure');c.autocommit=True;conns[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint,'context':e.diag.context}
  c=conns.pop(n,None)
  if c:c.close()
  raise
 finally:x['seconds']=time.time()-x['at'];save()


def ready(n,s,args=(),budget=1200):
 end=time.monotonic()+budget
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in (None,'55000','55P03','57014','08006') or time.monotonic()>end:raise
   time.sleep(5)


def business_rows(g):
 leader=ready(1,'SELECT partdist.group_leader_now(%s,ARRAY[3,47,51])',(g,))[0][0]
 assert leader in (3,47,51)
 return ready(leader,f'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_{g} ORDER BY id')


def history():
 return {p.name:hashlib.sha256(p.read_bytes()).hexdigest() for g in (102012,102013) for p in (root/'node51').glob('pg_raft*'+str(g)) if p.is_file()}


try:
 save()
 for n in (3,47):assert ready(n,'SELECT * FROM partdist.dtx_peek(102012,155652)')==[(1,4400024)]
 for n in ports:
  assert sql(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")==[(0,0,0,'on')]
 check='SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id'
 r['read_started']=True;save()
 r['after_commit']=sql(1,check,(list(r['chosen'].values()),));assert r['after_commit']==r['expected'];save()
 sql(1,'BEGIN');r['rollback_transaction_started']=True;save()
 for i in r['chosen'].values():sql(1,"UPDATE public.r29_witness_probe SET payload='post-move-rollback' WHERE id=%s",(i,))
 r['rollback_started']=True;save();sql(1,'ROLLBACK');r['rollback_returned']=True;save()
 r['after_rollback']=sql(1,check,(list(r['chosen'].values()),));assert r['after_rollback']==r['expected'];save()
 for g in (102012,102013):
  expected=sorted(r['before_business'][g]+[row for row in r['expected'] if row[0]==r['chosen'][g]])
  assert business_rows(g)==expected
 deadline=time.monotonic()+600
 while True:
  state={n:sql(n,'SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)')[0] for n in ports};r['cleanup']=state;save()
  if all(v==(0,0,0) for v in state.values()):break
  assert time.monotonic()<deadline,'original normal transaction cleanup remains pending';time.sleep(5)
 assert history()==r['retained_data_history']
 assert sql(51,'SELECT partdist.pg_raft_node_retirement_status()')[0][0]==r['seal']
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 for c in conns.values():c.close()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
