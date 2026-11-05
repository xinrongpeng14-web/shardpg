"""Read-only reconciliation after the first upgrade convergence deadline expired."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');out=root/'evidence'/'upgrade-data-r38'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
original=json.loads((out/'result.json').read_text());r={'scope':'read-only recovery verification; original timeout retained','original_error':original.get('error')}
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757};admitted=[1,2,3,49,51,57]
def save():(out/'resume.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=15);c.autocommit=True
 try:
  with c.cursor() as q:q.execute('SET statement_timeout=15000');q.execute(s);return q.fetchall()
 finally:c.close()
try:
 deadline=time.monotonic()+120
 while True:
  states={n:sql(n,'SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')[0] for n in admitted}
  if sum(v[0]=='leader' for v in states.values())==1 and all(v[2]==v[3]==v[4] for v in states.values()) and len({v[2] for v in states.values()})==1:break
  assert time.monotonic()<deadline,states;time.sleep(.5)
 after={n:sql(n,'SELECT partdist.pg_raft_node_identity_status(),partdist.pg_raft_membership_status(0)')[0] for n in ports}
 for n in ports:
  for f in ['node_id','system_identifier','incarnation','cluster_uuid','state']:assert original['before'][str(n)][0][f]==after[n][0][f],(n,f)
 for n in admitted:
  for f in ['cluster_uuid','generation','phase','config_index','config_term','committed_voters','committed_new_voters','learners','local_voter']:assert original['before'][str(n)][1][f]==after[n][1][f],(n,f)
 r['after']=after;r['states']=states
 r['business_gucs']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),to_regprocedure('partdist.pg_raft_group_admit_initial(bigint)') IS NOT NULL")[0] for n in ports}
 assert all(v==('on',0,True) for v in r['business_gucs'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'states':states,'original_deadline_failed':True}))
except BaseException as e:r['error']=repr(e);save();raise
