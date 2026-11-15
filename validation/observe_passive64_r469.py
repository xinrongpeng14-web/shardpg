"""Observe the original admission's control status and bounded node logs.
Normal Raft status routines may validate or recover durable state.
"""
import json,pathlib,socket,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/admit-node64-r466/result.json').read_text());assert prior['request_returned'] and prior['returncode']!=0
out=root/'evidence/observe-passive64-r469';out.mkdir(exist_ok=False)
r={'scope':__doc__,'operation_key':prior['operation_key'],'nodes':{}}
def save(): (out/'result.json').write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str))
try:
 for n,port in ((1,18732),(2,18733),(3,18734),(47,18747),(64,18764)):
  x=r['nodes'][str(n)]={};save()
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=30000 -c lock_timeout=2000',application_name='r469-passive-observe');c.autocommit=True
  try:
   with c.cursor() as q:
    for label,query in [('group','SELECT state,current_term,leader_node_id,commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0'),('membership','SELECT partdist.pg_raft_membership_status(0)'),('target_identity','SELECT partdist.pg_raft_registered_node_identity(64)'),('local_identity','SELECT partdist.pg_raft_node_identity_status()')]:
     try:q.execute(query);x[label]=q.fetchall()
     except psycopg2.Error as e:x[label+'_error']={'code':e.pgcode,'message':e.diag.message_primary}
     save()
  finally:c.close()
 for n in (1,2,3,47,64):
  files=list((root/f'node{n}').glob('log*'))
  r['nodes'][str(n)]['log_candidates']=[str(p) for p in files if p.is_file()]
  for p in files:
   if not p.is_file():continue
   with p.open('rb') as f:f.seek(max(0,p.stat().st_size-200000));data=f.read()
   (out/f'node{n}-{p.name}.tail').write_bytes(data)
 r['complete']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:save()
print(json.dumps({'complete':r.get('complete',False),'evidence':str(out)}))
