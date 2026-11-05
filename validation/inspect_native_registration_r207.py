"""Read-only native PREPARE registration/projection identity diagnosis; no state repair."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/native-registration-r207';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]}
for n,p in ((51,18751),(47,18747)):
 c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=20000 -c lock_timeout=2000',application_name='r207-native-registration');c.autocommit=True
 try:
  for s in ("SELECT current_setting('pg_partdist.node_id'),(SELECT groupid FROM pg_dist_local_group)","SELECT gid,transaction::text,prepared FROM pg_prepared_xacts ORDER BY gid","SELECT to_jsonb(p) FROM partdist.dtx_participant p WHERE dtxid IN (122881,122882) ORDER BY dtxid,gid","SELECT to_jsonb(p) FROM partdist.dtx_outcome p WHERE dtxid IN (122881,122882) ORDER BY dtxid","SELECT to_jsonb(p) FROM partdist.dtx_coord_tx p WHERE dtxid IN (122881,122882) ORDER BY dtxid"):
   x={'node':n,'sql':s,'at':time.time()};r['calls'].append(x)
   try:
    with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
   except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
   x['seconds']=time.time()-x['at'];(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
 finally:c.close()
r['finished']=True;(out/'result.json').write_text(json.dumps(r,indent=2,default=str));print(json.dumps(r,default=str))
