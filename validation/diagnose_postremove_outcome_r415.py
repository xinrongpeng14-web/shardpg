"""Observe the original r349 commit and unresolved read branches after its terminal result.
No repeated INSERT/COMMIT, manual PREPARED close, cleanup, membership change or
process signal. Canonical outcome is read through the independent RDL API.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
original=json.loads((root/'evidence/post-remove-business-resume-r412/result.json').read_text())
assert original.get('error') and original.get('post_move_business',{}).get('commit_returned')
out=root/'evidence/post-remove-outcome-r415';out.mkdir(exist_ok=False)
r={'scope':__doc__,'original_error':original['error'],'calls':[],'original_write_dtxid':155652,'original_coordinator_group':102012,'chosen':original['post_move_business']['chosen'],'expected':original['post_move_business']['expected']}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
for n,port in ((1,18732),(3,18734),(47,18747),(51,18751)):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=15,options='-c statement_timeout=120000 -c lock_timeout=2000',application_name='r415-original-outcome');c.autocommit=True
 try:
  queries=["SELECT gid,transaction::text,prepared FROM pg_prepared_xacts ORDER BY gid","SELECT partdist.dtx_pending_count()","SELECT dtxid,coord_gsid,phase,created_at FROM partdist.dtx_coord_tx ORDER BY dtxid","SELECT dtxid,gid,gsids,vote FROM partdist.dtx_coord_branch ORDER BY dtxid,gid","SELECT group_id,state,current_term,commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id IN (0,102012,102013)"]
  if n in (3,47):queries.insert(0,'SELECT * FROM partdist.dtx_peek(102012,155652)')
  for s in queries:
   x={'node':n,'sql':s,'at':time.time()};r['calls'].append(x);save()
   try:
    with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
   except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
   x['seconds']=time.time()-x['at'];save()
 finally:c.close()
 p=root/f'node{n}/server.log'
 with p.open('rb') as f:f.seek(max(0,p.stat().st_size-350000));(out/f'node{n}.log').write_bytes(f.read())
r['complete']=True;save();print(json.dumps({'evidence':str(out)}))
