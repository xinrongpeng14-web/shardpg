"""Read-only diagnosis of the retained group-102013 projection conflict at PLSN 1140."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/outcome-conflict-r192';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
for n,port,oid in ((3,18734,26233),(47,18747,27054),(51,18751,18496)):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=20000 -c lock_timeout=1000',application_name='r192-outcome-diagnose');c.autocommit=True
 def sql(s,args=()):
  x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
  try:
   with c.cursor() as q:q.execute(s,args);x['rows']=q.fetchall();return x['rows']
  except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'context':e.diag.context};return None
  finally:x['seconds']=time.time()-x['at'];save()
 try:
  rows=sql('SELECT to_jsonb(r),to_jsonb(d) FROM partdist.pg_raft_group_committed_records(102013,1139,1140) r CROSS JOIN LATERAL partdist.partwal_read_dtx_record_required(%s::oid,r.plsn,r.info,r.flags,decode(r.record_hex,\'hex\')) d',(oid,))
  if rows:
   tx=rows[0][1]['dtxid'];print(n,'original',rows,flush=True)
   for table in ('dtx_outcome','dtx_decision','dtx_commit_decided','dtx_coord_tx','dtx_coord_branch','dtx_participant'):
    rows=sql('SELECT to_jsonb(x) FROM partdist.'+table+' x WHERE dtxid=%s',(tx,));print(n,table,rows,flush=True)
   sql('SELECT r.plsn,to_jsonb(d) FROM partdist.pg_raft_group_committed_records(102013,0,partdist.pg_raft_group_committed_plsn(102013)) r CROSS JOIN LATERAL partdist.partwal_read_dtx_record_required(%s::oid,r.plsn,r.info,r.flags,decode(r.record_hex,\'hex\')) d WHERE d.dtxid=%s ORDER BY r.plsn',(oid,tx))
  sql('SELECT * FROM partdist.dtx_outcome_replay WHERE coord_gsid=102013')
 finally:c.close()
r['finished']=True;save()
