"""Read-only timings and original transaction outcome after the single r311 READ failed.
No business retry, state cleanup, configuration edit or process signal.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/native-r143-resume-r311/result.json').read_text());assert '143361' in old['error']
out=root/'evidence/normal-timeout-r328';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
for n,p in ((1,18732),(3,18734),(47,18747),(51,18751)):
 c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=15,options='-c statement_timeout=30000 -c lock_timeout=1000',application_name='r328-readonly');c.autocommit=True
 for s in ["SELECT * FROM partdist.dtx_peek(102012,143361)","SELECT to_jsonb(t) FROM partdist.dtx_coord_tx t WHERE txid=143361", "SELECT gid,transaction::text,prepared FROM pg_prepared_xacts", "SELECT partdist.dtx_pending_count()", "SELECT partdist.pg_raft_membership_status(102012)", "SELECT partdist.pg_raft_membership_status(102013)", "SELECT partdist.pg_raft_node_identity_status()", "SELECT partdist.pg_raft_registered_node_identity(51)","SELECT pid,application_name,state,wait_event_type,wait_event,left(query,500) FROM pg_stat_activity WHERE datname=current_database() AND state IS DISTINCT FROM 'idle' AND pid<>pg_backend_pid()"]:
  x={'node':n,'sql':s,'at':time.time()};r['calls'].append(x);save()
  try:
   with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
  except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
  finally:x['seconds']=time.time()-x['at'];save()
 c.close()
 log=root/f'node{n}/server.log'
 with log.open('rb') as f:f.seek(max(0,log.stat().st_size-200000));(out/f'node{n}.log').write_bytes(f.read())
r['complete']=True;save();print(json.dumps({'evidence':str(out)}))
