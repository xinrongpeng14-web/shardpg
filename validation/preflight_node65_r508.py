"""Inspect current fixture state before preparing a never-existing node65.
Raft status readers can perform normal recovery; no node or membership is created.
"""
import hashlib,json,os,pathlib,socket,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
package=json.loads((root/'evidence/prepare-runtime65-r506/result.json').read_text());assert package['passed']
assert not (root/'node65').exists()
for suffix in ('','.lock'):assert not os.path.lexists('/tmp/.s.PGSQL.18765'+suffix)
with socket.socket(socket.AF_INET,socket.SOCK_STREAM) as probe:probe.bind(('127.0.0.1',18765))
out=root/'evidence/preflight-node65-r508';out.mkdir(exist_ok=False);r={'scope':__doc__,'nodes':{},'started':time.time()}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str));p.replace(out/'result.json')
try:
 save();leaders=[]
 for n,p in ((1,18732),(2,18733),(3,18734),(47,18747),(64,18764)):
  c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=60000 -c lock_timeout=2000',application_name='r508-node65-preflight');c.autocommit=True
  try:
   with c.cursor() as q:
    q.execute("SELECT current_setting('pg_raft.node_id')::int,current_setting('data_directory'),partdist.pg_raft_node_identity_status(),partdist.pg_raft_membership_status(0),partdist.pg_raft_registered_node_identity(65),partdist.node_group_capacity(),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")
    node,data,identity,membership,registered,capacity,prepared,pending,coord,vacu=q.fetchone()
    assert node==n and data==str(root/f'node{n}') and identity['node_id']==n and identity['state']=='active'
    assert registered is None,(n,registered)
    assert membership['phase']=='stable' and membership['committed_voters']==[1,2,3,47,64] and not membership['learners'],(n,membership)
    assert (prepared,pending,coord,vacu)==(0,0,0,'on'),(n,prepared,pending,coord,vacu)
    r['nodes'][str(n)]={'identity':identity,'membership':membership,'capacity':capacity,'registered65':registered};save()
    if membership['role']=='leader':
     q.execute('SELECT partdist.pg_raft_group_quorum_alive(0)');alive=q.fetchone()[0];leaders.append((n,alive));r['leader_observation']=[n,alive];save()
  finally:c.close()
 assert len(leaders)==1 and leaders[0][1] is True,leaders
 c=psycopg2.connect(host='127.0.0.1',port=18732,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20)
 try:
  with c.cursor() as q:
   q.execute('SELECT (SELECT count(*) FROM partdist.node_map WHERE node_id=65 OR port=18765),(SELECT count(*) FROM pg_dist_node WHERE nodeport=18765)');assert q.fetchone()==(0,0)
 finally:c.close()
 space=os.statvfs(root);r['free_bytes']=space.f_bavail*space.f_frsize;assert r['free_bytes']>1024*1024*1024
 script=pathlib.Path('/work/pg-install-r506-legacy/share/postgresql/extension/pg_partdist--1.0.sql')
 assert hashlib.sha256(script.read_bytes()).hexdigest()==package['private_sql_sha256']
 r['passed']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:r['finished']=time.time();save()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
