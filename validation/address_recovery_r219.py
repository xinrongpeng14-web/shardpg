"""Observe ordinary r217 address projection recovery and original registration cleanup, without repairing rows. Read only."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/address-recovery-r219';out.mkdir(exist_ok=False);r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
try:
 assert json.loads((root/'evidence/upgrade-recovery-r217/result.json').read_text())['installed']
 for n,port in ((47,18747),(1,18732)):
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=30000 -c lock_timeout=2000',application_name='r219-address-observer');c.autocommit=True
  try:
   for s in ('SELECT to_jsonb(m) FROM partdist.node_map m ORDER BY node_id',
    'SELECT partdist.pg_raft_registered_node_identity(51),partdist.pg_raft_registered_node_identity(57)',
    'SELECT dtxid,coord_gsid,phase FROM partdist.dtx_coord_tx ORDER BY dtxid',
    'SELECT dtxid,coord_gsid,verdict,commit_ts,decided_plsn FROM partdist.dtx_outcome WHERE dtxid IN (122881,122882)',
    "SELECT pid,backend_type,state,wait_event_type,wait_event,pg_blocking_pids(pid),left(query,400) FROM pg_stat_activity WHERE state='active'"):
    x={'node':n,'sql':s,'at':time.time()};r['calls'].append(x);save()
    try:
     with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
    except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail}
    x['seconds']=time.time()-x['at'];save()
  finally:c.close()
 r['finished']=True
finally:save()
print(str(out))
