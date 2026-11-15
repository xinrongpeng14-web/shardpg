"""Read the exact branch evidence after r367's node47 unknown result. No
business transaction, marker repair, replay toggle or decision write. Retain
server errors and SQL timings to distinguish bounded lookup from missing data.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/post-remove-business-resume-r412/result.json').read_text()).get('error')
out=root/'evidence/post-remove-orphan-diagnostic-r417';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
try:
 for n,port,oid in ((47,18747,27054),):
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=120000 -c lock_timeout=2000',application_name='r417-orphan-diagnostic');c.autocommit=True
  try:
   for s,args in [('SELECT partdist.shard_clog_recovery_identity(%s::oid,81920)',(oid,)),('SELECT * FROM partdist.prepared_branch_decision(%s::oid,81920,4400023)',(oid,)),('SELECT * FROM partdist.dtx_peek(102012,155652)',())]:
    x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
    try:
     with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall()
    except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'context':e.diag.context}
    x['seconds']=time.time()-x['at'];save()
  finally:c.close()
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-150000));(out/f'node{n}.log').write_bytes(f.read())
 r['complete']=True
finally:save()
print(json.dumps({'evidence':str(out)}))
