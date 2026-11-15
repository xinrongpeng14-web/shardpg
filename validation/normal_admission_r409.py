"""After the real normal migration/cleanup/removal closure has passed, prepare
and admit a fresh nondefault node63 for the next three-voter fault topology.
Do not reuse a retired incarnation. Only this disposable fixture is touched.
This does not itself grant data-group votes or claim fault acceptance.
"""
import hashlib,json,os,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/normal-admission-r409';out.mkdir(exist_ok=False)
r={'scope':__doc__,'commands':[],'calls':[]};cs={};ports={1:18732,2:18733,3:18734,47:18747,51:18751,63:18763}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def run(command,label,timeout=660):
 x={'command':command,'label':label,'at':time.time()};r['commands'].append(x);save()
 with (out/(label+'.log')).open('w') as f:
  p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,env=dict(os.environ,PGPASSFILE=str(root/'pgpass'),PYTHONDONTWRITEBYTECODE='1'),timeout=timeout)
 x['code']=p.returncode;x['seconds']=time.time()-x['at'];save();assert p.returncode==0,label
def sql(n,s):
 x={'node':n,'sql':s,'at':time.time()};r['calls'].append(x);save()
 try:
  c=cs.get(n)
  if c is None or c.closed:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r409-fresh-admission');c.autocommit=True;cs[n]=c
  with c.cursor() as q:q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:x['seconds']=time.time()-x['at'];save()
try:
 end=time.monotonic()+24000;save()
 while True:
  p=root/'evidence/post-remove-business-resume-r412/result.json'
  if p.exists():
   prior=json.loads(p.read_text());assert not prior.get('error'),prior.get('error')
   if prior.get('passed'):break
  assert time.monotonic()<end,'normal closure still incomplete; node63 not created';time.sleep(10)
 for name in ('post-remove-business-resume-r412','cli-timing-r375','cli-timing-probe-r376'):
  assert json.loads((root/'evidence'/name/'result.json').read_text())['passed'],name
 assert not (root/'node63').exists(),'preserve any existing new-node preparation'
 seal=sql(51,'SELECT partdist.pg_raft_node_retirement_status()')[0][0]
 assert seal==json.loads((root/'evidence/finish-remove-only-r405/result.json').read_text())['source_seal'] and seal['state']=='retired'
 cs.pop(51).close()
 run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/'node51'),'-w','-t','60','-m','fast','stop'],'park-confirmed-retired51',90)
 # The DSOs remain r357. Install the matching current extension SQL for a
 # NEW database; existing database functions have already been upgraded by
 # the targeted r370 path. No live shared object replacement occurs here.
 source=pathlib.Path('/source/pg-partdist-src/sql/pg_partdist--1.0.sql')
 sharedir=pathlib.Path(subprocess.check_output([pg+'/pg_config','--sharedir'],text=True).strip())
 assert sharedir.is_relative_to('/work/pg-install')
 dest=sharedir/'extension/pg_partdist--1.0.sql'
 assert dest.is_file() and not dest.is_symlink()
 data=source.read_bytes();tmp=dest.with_name(dest.name+'.r409-new')
 with tmp.open('xb') as f:f.write(data);f.flush();os.fsync(f.fileno())
 os.chmod(tmp,0o644);tmp.replace(dest)
 fd=os.open(dest.parent,os.O_RDONLY|os.O_DIRECTORY)
 try:os.fsync(fd)
 finally:os.close(fd)
 r['new_database_sql_sha256']=hashlib.sha256(data).hexdigest();save()
 run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),'PYTHONDONTWRITEBYTECODE=1','python3','/source/validation/prepare_node63_r408.py'],'prepare-and-repeat-node63',1800)
 cli=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py','--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres','--psql',pg+'/psql','--timeout','600','--connect-timeout','30','add-node','--host','127.0.0.1','--port','18763','--node-name','edge63-recovery']
 run(cli+['--check'],'add-precheck63');run(cli,'add-first63');run(cli,'add-repeat63')
 r['memberships']={}
 for n in (1,2,3,47,63):
  m=sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
  assert m['phase']=='stable' and m['committed_voters']==[1,2,3,47,63]
  identity=sql(n,'SELECT partdist.pg_raft_registered_node_identity(63)')[0][0];assert identity['state']=='active'
  assert sql(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")==[(0,0,0,'on')]
  r['memberships'][n]=m;save()
 r['passed']=True
except BaseException as e:r['error']=repr(e);raise
finally:
 save()
 for c in cs.values():c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
