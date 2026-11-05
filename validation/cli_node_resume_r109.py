"""Actual shardpgctl read-only preflight and idempotent add on the disposable cluster.
Uses persistent voting identities although discovery lists omit later voters.
Does not prepare a new PGDATA or claim migration/retirement acceptance.
"""
import json,os,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-schema-guards-r109/result.json').read_text())['passed']
assert json.loads((root/'evidence/node-admission-live-r108/result.json').read_text())['passed']
out=root/'evidence/cli-node-resume-r109';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def observe():
 c=psycopg2.connect(host='127.0.0.1',port=18732,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),options='-c statement_timeout=30000');c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute("SELECT partdist.pg_raft_membership_status(0),current_setting('pg_raft.peers'),current_setting('shardpg.first_shard_coordinator')");s=q.fetchone()
   q.execute("SELECT operation_key,identity,stage_id,address_id,activate_id FROM partdist.node_admission_intent WHERE identity->>'node_id'='51'");intent=q.fetchall()
  return dict(membership=s[0],peers=s[1],vacu=s[2],intent=intent)
 finally:c.close()
try:
 r['before']=observe();save()
 cmd=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py',
      '--psql','/work/pg-install/bin/psql','--user','postgres','--database','postgres',
      '--coordinator-host','127.0.0.1','--coordinator-port','18732','--timeout','600',
      'add-node','--host','127.0.0.1','--port','18751']
 for label,extra in [('check',['--check']),('repeat',[])]:
  x={'label':label,'command':cmd+extra,'at':time.time()};r['steps'].append(x);save()
  p=subprocess.run(cmd+extra,env=dict(os.environ,PGPASSFILE=str(root/'pgpass')),capture_output=True,text=True,timeout=1400)
  (out/(label+'.stdout.log')).write_text(p.stdout);(out/(label+'.stderr.log')).write_text(p.stderr)
  x.update(code=p.returncode,seconds=time.time()-x['at']);save();assert p.returncode==0,label
 r['after']=observe()
 assert r['after']['membership']['committed_voters']==[1,2,3,49,51] and r['after']['membership']['config_index']==539
 assert r['after']['intent']==r['before']['intent'] and r['after']['peers']==r['before']['peers'] and r['after']['vacu']=='on'
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:r['error']=repr(e);save();raise
