"""Observe election and physical route convergence after the real promoted primary's restart, without forcing a campaign or changing metadata."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/data-membership-r66-r2/result.json').read_text());assert prior['passed']
out=root/'evidence/data-membership-post-restart-r66';out.mkdir(exist_ok=False);r={'scope':__doc__,'observations':[]};deadline=time.monotonic()+240;stable=0
try:
 while True:
  sample={};ok=False
  try:
   for n in (2,3):
    c=psycopg2.connect(host='127.0.0.1',port=18731+n,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=45000 -c lock_timeout=2000');c.autocommit=True
    try:
     with c.cursor() as q:
      q.execute('SELECT partdist.pg_raft_membership_status(102012)');sample[n]=q.fetchone()[0]
      q.execute('SELECT primary_node,primary_term FROM partdist.partition_map WHERE partition_id=102012');sample[str(n)+'route']=q.fetchall()
    finally:c.close()
   a,b=sample[2],sample[3]
   ok=bool(a and b and not a['local_voter'] and a['role']=='follower' and a['config_index']==76 and b['local_voter'] and b['role']=='leader' and b['current_term']>=24 and b['config_index']==76 and b['journal_commit_index']==b['last_log_index']==b['last_applied'] and sample['3route']==[(3,b['current_term'])] and sample['2route']==sample['3route'])
  except psycopg2.Error as e:sample['error']={'code':e.pgcode,'message':str(e)[:700]}
  r['observations'].append(sample);(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
  if ok:
   if not stable:stable=time.monotonic()
   if time.monotonic()-stable>=20:break
  else:stable=0
  assert time.monotonic()<deadline,'post-restart election/route did not converge';time.sleep(3)
 r['passed']=True
except BaseException as e:
 r['error']=repr(e)
 for n in (1,2,3):(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-140000:])
 raise
finally:(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
print(json.dumps({'passed':True,'evidence':str(out)}))
