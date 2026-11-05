"""Read-only physical fingerprints of the disabled node51 replica and live peers. Diagnostic equality alone does not authorize replay, voting, warning removal or cleanup; no progress/markers are changed."""
import concurrent.futures,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/disabled-fingerprint-r236';out.mkdir(exist_ok=False)
def node(n,port,oid):
 r={'node':n,'calls':[]}
 def save():(out/f'node{n}.json').write_text(json.dumps(r,indent=2,default=str))
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r236-disabled-fingerprint');c.autocommit=True
 try:
  for key,s,args in (
   ('before','SELECT to_jsonb(s) FROM partdist.pg_raft_group_status() s WHERE group_id=102013',()),
   ('fingerprint','SELECT partdist.shard_physical_fingerprint(%s::oid)',(oid,)),
   ('after','SELECT to_jsonb(s) FROM partdist.pg_raft_group_status() s WHERE group_id=102013',()),
   ('pending','SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count()',())):
   x={'stage':key,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
   try:
    with c.cursor() as q:q.execute(s,args);x['rows']=q.fetchall()
   except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail}
   x['seconds']=time.time()-x['at'];save()
  r['finished']=True
 finally:c.close();save()
 return r
with concurrent.futures.ThreadPoolExecutor(max_workers=3) as p:
 results=list(p.map(lambda x:node(*x),((3,18734,26233),(47,18747,27054),(51,18751,18496))))
r={'scope':__doc__,'finished':True,'all_fingerprints_available':all('rows' in x['calls'][1] for x in results)}
if r['all_fingerprints_available']:r['exact_equal']=all(x['calls'][1]['rows']==results[0]['calls'][1]['rows'] for x in results)
(out/'result.json').write_text(json.dumps(r,indent=2));print(json.dumps(r))
