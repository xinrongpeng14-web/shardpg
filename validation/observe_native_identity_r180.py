"""Observe native/logical and replayed/physical identity after original follower catchup."""
import pathlib,json,socket,time,hashlib
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/native-identity-observe-r180';out.mkdir(exist_ok=False);r={'calls':[]}
c=psycopg2.connect(host='127.0.0.1',port=18734,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=60000 -c lock_timeout=2000',application_name='r180-native-identity-observer');c.autocommit=True
for s in ("SELECT partdist.shard_clog_recovery_identity(26300,65536)","SELECT * FROM partdist.replay_status() WHERE shard=26300","SELECT to_jsonb(p) FROM pg_prepared_xacts p","SELECT partdist.dtx_pending_count()","SELECT partdist.pending_verdict_replayed(26300,114689,65536,3400008,1,3400009,114689,102012)"):
 x={'sql':s,'at':time.time()};r['calls'].append(x)
 try:
  with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'context':e.diag.context}
 x['seconds']=time.time()-x['at'];(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
c.close();print(json.dumps(r,indent=2,default=str))
