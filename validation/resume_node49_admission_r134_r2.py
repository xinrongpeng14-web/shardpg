"""Resume the original node49 add request at citus_registered using the real
CLI. Do not mark its operation complete by hand or recreate cleaned replicas.
The existing committed control membership and node identity must stay intact.
"""
import hashlib,json,os,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/business-replica-verify-r132/result.json').read_text())['passed']
assert json.loads((root/'evidence/resume-node49-admission-r134/result.json').read_text()).get('error')
out=root/'evidence/resume-node49-admission-r134-r2';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]}
ports={1:18732,49:18749}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,
   options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r134-admission-resume');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall();return x['result']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary or str(e),'detail':e.diag.message_detail};raise
 finally:
  if c:c.close()
  x['seconds']=time.time()-x['at'];save()
def history():
 return {p.name:hashlib.sha256(p.read_bytes()).hexdigest() for g in (102012,102013) for p in (root/'node49').glob('pg_raft*'+str(g)) if p.is_file()}
try:
 r['operation_before']=sql(1,"SELECT to_jsonb(o) FROM partdist.scale_operation o WHERE target_node=49 AND operation_kind='add_node'")[0][0]
 assert r['operation_before']['confirmed_stage']=='citus_registered'
 r['identity_before']=sql(49,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
 r['control_before']=sql(1,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
 r['storage_before']=sql(49,'SELECT partdist.node_retirement_storage_status()')[0][0];assert r['storage_before']['idle']
 r['history_before']=history()
 command=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py','--coordinator-host','127.0.0.1','--coordinator-port','18732',
  '--user','postgres','--psql','/work/pg-install/bin/psql','--timeout','600','--connect-timeout','20','add-node','--host','127.0.0.1','--port','18749']
 r['command']=command;save();start=time.time()
 p=subprocess.run(command,env=dict(os.environ,PGPASSFILE=str(root/'pgpass')),capture_output=True,text=True,timeout=660)
 (out/'original-add-retry.log').write_text(p.stdout+p.stderr);r['cli']={'code':p.returncode,'seconds':time.time()-start};save();assert p.returncode==0
 r['operation_after']=sql(1,'SELECT to_jsonb(o) FROM partdist.scale_operation o WHERE operation_key=%s',(r['operation_before']['operation_key'],))[0][0]
 assert r['operation_after']['confirmed_stage']=='complete'
 assert r['operation_after']['created_at']==r['operation_before']['created_at']
 assert sql(49,'SELECT partdist.pg_raft_node_identity_status()')[0][0]==r['identity_before']
 control=sql(1,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
 assert all(control[k]==r['control_before'][k] for k in ('config_index','committed_voters','learners'))
 assert sql(49,'SELECT partdist.node_retirement_storage_status()')[0][0]['idle']
 assert history()==r['history_before'],'add retry modified retired data group history'
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-250000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
