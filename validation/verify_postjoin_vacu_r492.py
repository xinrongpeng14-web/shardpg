"""Verify existing business rows and a new VACU rollback after node64 joins.
No committed business writes. On disconnect, preserve this transaction's
record and inspect the cluster; never repeat an uncertain business operation.
"""
import json,os,pathlib,socket,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/repeat-admit-node64-r489/result.json').read_text())['passed']
original=json.loads((root/'evidence/post-remove-business-resume-r412/result.json').read_text())
chosen={int(g):int(v) for g,v in original['post_move_business']['chosen'].items()}
expected=[tuple(x) for x in original['post_move_business']['expected']];assert set(chosen)=={102012,102013} and len(expected)==2
out=root/'evidence/verify-postjoin-vacu-r492';out.mkdir(exist_ok=False)
r={'scope':__doc__,'chosen':chosen,'expected':expected,'calls':[],'rollback_started':False,'rollback_returned':False};conns={}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str));p.replace(out/'result.json')
def run(n,port,s,args=()):
 rec={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(rec);save()
 try:
  c=conns.get(n)
  if c is None:
   c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=30,options='-c statement_timeout=300000 -c lock_timeout=2000 -c citus.override_table_visibility=false',application_name='r492-postjoin-vacu');c.autocommit=True;conns[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);rec['rowcount']=q.rowcount;rec['rows']=q.fetchall() if q.description else None;return rec['rows']
 except psycopg2.Error as e:rec['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:rec['elapsed']=time.time()-rec['at'];save()
ports=((1,18732),(2,18733),(3,18734),(47,18747),(64,18764))
check='SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id'
try:
 save()
 for n,p in ports:
  state=run(n,p,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")
  assert state==[(0,0,0,'on')],(n,state)
 before=run(1,18732,check,(list(chosen.values()),));assert before==expected,(before,expected)
 run(1,18732,'BEGIN');r['transaction_started']=True;save()
 for value in chosen.values():
  run(1,18732,"UPDATE public.r29_witness_probe SET payload='postjoin-rollback-r492' WHERE id=%s",(value,));assert r['calls'][-1]['rowcount']==1
 r['rollback_started']=True;save();run(1,18732,'ROLLBACK');r['rollback_returned']=True;save()
 after=run(1,18732,check,(list(chosen.values()),));assert after==expected,(after,expected)
 deadline=time.monotonic()+600
 while True:
  state={n:run(n,p,'SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)')[0] for n,p in ports};r['cleanup']=state;save()
  if all(v==(0,0,0) for v in state.values()):break
  assert time.monotonic()<deadline,'postjoin transaction cleanup still pending';time.sleep(5)
 r['passed']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:
 r['finished']=time.time();save()
 for c in conns.values():c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
