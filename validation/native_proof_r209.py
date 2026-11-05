"""Observe original native branch proof and retry public recovery without new business writes.
The native verifier may ask the identity-bound current leader to complete the
same original read-only parent through normal Raft confirmation.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/native-proof-r209';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
c=psycopg2.connect(host='127.0.0.1',port=18751,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=120000 -c lock_timeout=2000',application_name='r209-native-proof');c.autocommit=True
queries=[('prepared','SELECT gid,transaction::text FROM pg_prepared_xacts ORDER BY gid',()),
 ('routes','SELECT partition_id,primary_node FROM partdist.partition_map WHERE partition_id IN (102012,102013)',())]
for tx in (122881,122882):
 queries += [(f'peek-{tx}','SELECT * FROM partdist.dtx_peek(102013,%s)',(tx,)),
  (f'proof-{tx}','SELECT partdist.native_prepared_verdict_verified(%s,5,false)',(f'shardpg_fc_{tx}_102013_2',))]
queries += [('recover','SELECT partdist.dtx_recover_prepared(0)',()),('after','SELECT gid,transaction::text FROM pg_prepared_xacts ORDER BY gid',())]
try:
 for label,s,args in queries:
  x={'label':label,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
  try:
   with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall()
  except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'context':e.diag.context}
  x['seconds']=time.time()-x['at'];save();print(label,x.get('rows',x.get('error')),flush=True)
finally:c.close()
r['finished']=True;save()
