"""Normally stop two already-retired dedicated instances after restart proof.
All five current members stay running. No active voter, learner, business
replica, container or other data directory is stopped or modified here.
"""
import json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
recovery=json.loads((root/'evidence/upgrade-recovery-r167/result.json').read_text());assert recovery['passed']
out=root/'evidence/park-retired-r165';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'commands':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def query(n,s,args=()):
 c=psycopg2.connect(host='127.0.0.1',port={1:18732,49:18749,57:18757}[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r165-retired-parking');c.autocommit=True
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);rows=q.fetchall()
  r['calls'].append({'node':n,'sql':s,'args':args,'rows':rows});save();return rows
 finally:c.close()
try:
 m=query(1,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
 assert m['committed_voters']==[1,2,3,47,51] and m['phase']=='stable' and m['learners']==[]
 for n in (49,57):
  assert query(1,'SELECT partdist.pg_raft_registered_node_identity(%s)',(n,))[0][0]['state']=='retired'
  assert query(1,'SELECT count(*) FROM pg_dist_node WHERE nodename=%s AND nodeport=%s',('127.0.0.1',18749 if n==49 else 18757))==[(0,)]
  assert query(n,'SELECT partdist.pg_raft_node_retirement_status()')[0][0]['state']=='retired'
  assert query(n,'SELECT (SELECT count(*) FROM partdist.shard_identity),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count()')==[(0,0,0)]
  cmd=['runuser','-u','postgres','--','/work/pg-install/bin/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60','-m','fast','stop']
  x={'command':cmd,'at':time.time()};r['commands'].append(x);save()
  p=subprocess.run(cmd,capture_output=True,text=True,timeout=90);(out/f'stop-{n}.log').write_text(p.stdout+p.stderr);x['code']=p.returncode;save();assert p.returncode==0
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
