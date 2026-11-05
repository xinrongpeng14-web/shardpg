"""Observe the original follower's durable replay before native completion; no writes."""
import pathlib,json,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/follower-verdict-observe-r178-r2';out.mkdir(exist_ok=False);r={'calls':[]}
for n,port,oid in ((3,18734,26300),(51,18751,18689),(47,18747,27042)):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r178-follower-observer');c.autocommit=True
 for s in (f"SELECT partdist.shard_clog_recovery_identity({oid},65536)",f"SELECT * FROM partdist.replay_status() WHERE shard={oid}",f"SELECT to_jsonb(p) FROM partdist.follower_partition_map p WHERE partition_id=102012",f"SELECT partdist.pending_verdict_replayed({oid},114689,65536,3400008,1,3400009,114689,102012)"):
  x={'node':n,'sql':s,'at':time.time()};r['calls'].append(x)
  try:
   with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
  except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'context':e.diag.context}
  x['seconds']=time.time()-x['at'];(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
 c.close()
print(json.dumps(r,indent=2,default=str))
