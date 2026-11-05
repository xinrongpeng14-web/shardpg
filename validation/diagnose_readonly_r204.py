"""Read-only production verifier diagnosis for the retained native read-only branches. Verifiers sync existing bytes; no terminal is appended."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r200/result.json').read_text())['installed']
out=root/'evidence/readonly-verifier-r204';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
for n,port,g,oid,writers in ((51,18751,102012,18689,(1407374883679834,1407374883679847)),(47,18747,102013,27054,(1970324837102873,1970324837102896)),(3,18734,102013,26233,(1970324837102873,1970324837102896))):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r204-readonly-verifier');c.autocommit=True
 try:
  queries=[('prepared','SELECT gid,transaction::text FROM pg_prepared_xacts ORDER BY gid',()),('warning','SELECT partdist.shard_divergence(%s::oid)',(oid,))]
  for tx,writer in zip((122881,122882),writers):
   queries += [(f'records-{tx}','SELECT * FROM partdist.pg_raft_group_committed_writer_records(%s,0,partdist.pg_raft_group_committed_plsn(%s),%s) ORDER BY plsn',(g,g,writer)),(f'verify-{tx}','SELECT partdist.native_branch_verdict_verified(%s::oid,%s,102013,%s,2,0)',(oid,tx,writer))]
  for label,s,args in queries:
   x={'node':n,'label':label,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
   try:
    with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall()
   except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'context':e.diag.context}
   x['seconds']=time.time()-x['at'];save()
 finally:c.close()
r['finished']=True;save()
print(json.dumps({'finished':True,'evidence':str(out)}))
