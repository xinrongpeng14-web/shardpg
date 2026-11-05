"""Read-only observation of the original node47 admission after activation paused."""
import json,pathlib,socket,time,psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/admission-observe-r163-r2';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
for n,p in ((1,18732),(47,18747)):
 c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=30000 -c lock_timeout=2000',application_name='r163-admission-observe');c.autocommit=True
 try:
  for s in ("SELECT partdist.pg_raft_node_identity_status()","SELECT partdist.pg_raft_membership_status(0)","SELECT pid,application_name,state,wait_event_type,wait_event,left(query,300),pg_blocking_pids(pid) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state<>'idle' ORDER BY pid"):
   d={'node':n,'sql':s,'at':time.time()};r['calls'].append(d);save()
   try:
    with c.cursor() as q:q.execute(s);d['rows']=q.fetchall()
   except psycopg2.Error as e:d['error']={'code':e.pgcode,'message':e.diag.message_primary}
   d['seconds']=time.time()-d['at'];save()
 finally:c.close()
 pth=root/f'node{n}/server.log'
 with pth.open('rb') as f:f.seek(max(0,pth.stat().st_size-200000));(out/f'node{n}.log').write_bytes(f.read())
r['observation_complete']=True;save();print(str(out))
