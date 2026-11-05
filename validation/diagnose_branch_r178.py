"""Read-only candidate/authority diagnosis of the retained original branch under r177."""
import pathlib,json,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/branch-diagnose-r178';out.mkdir(exist_ok=False);r={'calls':[]}
c=psycopg2.connect(host='127.0.0.1',port=18751,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=120000 -c lock_timeout=2000',application_name='r178-branch-diagnosis');c.autocommit=True
for s in ("SELECT m.*,partdist.shard_clog_recovery_identity(18689,m.sxid) FROM partdist.partwal_prepare_sxid(18689,114689,1064) m",
          "SELECT * FROM partdist.prepared_branch_decision(18689,65536,3400008)",
          "SELECT * FROM partdist.shard_vacuum_watermarks(18689)"):
 x={'sql':s,'at':time.time()};r['calls'].append(x)
 try:
  with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'context':e.diag.context}
 x['seconds']=time.time()-x['at'];(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
c.close();print(json.dumps(r,indent=2,default=str))
