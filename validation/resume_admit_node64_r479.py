"""Resume the original node64 add once after FINAL, to complete metadata registration.
A timeout, disconnect, or nonzero exit is not proof of nonexecution. Preserve
this request and investigate its deterministic operation key before retry.
The legacy SQL definitions were explicitly aligned by r464, outside the CLI.
"""
import hashlib,json,os,pathlib,socket,subprocess,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
for name in ('prepare-node64-r459','precheck-node64-r463','align-node64-legacy-sql-r464'):
 assert json.loads((root/'evidence'/name/'result.json').read_text())['passed'],name
waits=[root/'evidence/wait-passive64-r470/result.json',root/'evidence/wait-passive64-r473/result.json',root/'evidence/verify-passive64-r475/result.json']
assert any(p.exists() and json.loads(p.read_text()).get('passed') for p in waits), 'passive catch-up not yet confirmed'
observed=json.loads((root/'evidence/observe-admission64-r478/result.json').read_text());assert observed['complete']
for node in ('1','2','3','47','64'):
 m=observed['nodes'][node]['membership'][0][0];assert m['phase']=='stable' and m['committed_voters']==[1,2,3,47,64] and m['last_applied']>=928
 assert observed['nodes'][node]['promote_request'][0][0]['state']=='final_committed'
cmp=json.loads((root/'evidence/compare-newnode-sql-r465/result.json').read_text());assert cmp['complete']
known=['partdist.r52_runtime_diagnostic()','partdist.r60_runtime_diagnostic()','partdist.r64_runtime_diagnostic()']
d=cmp['differences']['64'];assert d['missing']==known and not d['extra'] and not d['changed'] and d['versions_equal']
out=root/'evidence/resume-admit-node64-r479';out.mkdir(exist_ok=False)
r={'scope':__doc__,'request_started':False,'request_returned':False,'request_status':'not_submitted','commands':[],'observations':{}}
def save():
 tmp=out/'result.tmp';tmp.write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str));tmp.replace(out/'result.json')
def sql(node,port,stmt):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=60000 -c lock_timeout=2000',application_name='r479-admission-observe')
 try:
  with c.cursor() as q:q.execute(stmt);return q.fetchall()
 finally:c.close()
try:
 save()
 ident=sql(64,18764,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
 assert ident['state'] in ('not_admitted','staging','active') and ident['node_id']==64
 prepare=json.loads((root/'evidence/prepare-node64-r459/result.json').read_text());original=prepare['identity']
 assert all(ident[k]==original[k] for k in ('node_id','cluster_uuid','incarnation','system_identifier','genesis'))
 key='add:'+ident['cluster_uuid']+':64:'+ident['incarnation'];r['operation_key']=key;r['identity']=ident
 assert key==json.loads((root/'evidence/admit-node64-r466/result.json').read_text())['operation_key']
 r['registration_before']=sql(1,18732,'SELECT (SELECT count(*) FROM partdist.node_map WHERE node_id=64),(SELECT count(*) FROM pg_dist_node WHERE nodeport=18764)');assert r['registration_before']==[(1,0)]
 for n,p in ((1,18732),(2,18733),(3,18734),(47,18747)):
  m=sql(n,p,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
  assert m['phase']=='stable' and m['committed_voters']==[1,2,3,47,64],(n,m)
  r['observations'][str(n)]={'membership_before':m};save()
 command=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py','--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres','--psql','/work/pg-install-r458-legacy/bin/psql','--timeout','600','--connect-timeout','30','add-node','--host','127.0.0.1','--port','18764','--node-name','edge64-legacy']
 r['commands'].append(command);r['request_started']=True;r['request_status']='result_unknown';save()
 with (out/'add-resume.log').open('x') as f:
  p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,env=dict(os.environ,PGPASSFILE=str(root/'pgpass'),PYTHONDONTWRITEBYTECODE='1'),timeout=1800)
 r['returncode']=p.returncode;r['request_returned']=True
 r['request_status']='returned_success' if p.returncode==0 else 'nonzero_requires_status_check';save()
 if p.returncode!=0:raise RuntimeError('add-node returned nonzero; inspect original operation and actual control membership before retry')
 for n,p in ((1,18732),(2,18733),(3,18734),(47,18747),(64,18764)):
  m=sql(n,p,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
  identity=sql(n,p,'SELECT partdist.pg_raft_registered_node_identity(64)')[0][0]
  counts=sql(n,p,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")
  r['observations'].setdefault(str(n),{}).update({'membership_after':m,'node64_identity':identity,'transactions':counts});save()
  assert m['phase']=='stable' and m['committed_voters']==[1,2,3,47,64],(n,m)
  assert identity['state']=='active' and counts==[(0,0,0,'on')],(n,identity,counts)
 r['passed']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:r['finished']=time.time();save()
print(json.dumps({'passed':r.get('passed',False),'operation_key':r.get('operation_key'),'evidence':str(out)}))
