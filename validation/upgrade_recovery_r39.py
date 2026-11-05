"""Install r39 only in the marked disposable fixture; preserve prepared xact and failed ingress."""
import hashlib,json,pathlib,socket,subprocess,time,sys
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
out=root/'evidence'/'upgrade-recovery-r39';install_resume='--install-resume' in sys.argv;resume='--resume' in sys.argv or install_resume
out.mkdir(exist_ok=resume)
r=json.loads((out/('resume.json' if install_resume else 'result.json')).read_text()) if resume else {'scope':__doc__,'steps':[]}
if resume:r['install_failure' if install_resume else 'original_failure']=r.pop('error');r['resume_steps']=[]
prefix='install-resume-' if install_resume else 'resume-' if resume else ''
def save():(out/(prefix+'result.json' if install_resume else 'resume.json' if resume else 'result.json')).write_text(json.dumps(r,indent=2,default=str))
def normalize(v):return json.loads(json.dumps(v,default=str))
def sql(n,s,args=(),autocommit=True):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=15,options='-c statement_timeout=20000 -c lock_timeout=2000',application_name='r39-upgrade-verifier');c.autocommit=autocommit
 try:
  with c.cursor() as q:q.execute(s,args);return q.fetchall()
 finally:c.close()
def run(args,label,postgres=False):
 p=subprocess.run((['runuser','-u','postgres','--'] if postgres else [])+args,capture_output=True,text=True,timeout=180)
 (out/(prefix+label+'.log')).write_text(p.stdout+p.stderr);r['resume_steps' if resume else 'steps'].append({'label':label,'code':p.returncode});save();assert p.returncode==0,label
def ctl(n,a):
 run(['env','PGPASSFILE='+str(root/('node47.pgpass' if n==47 else 'pgpass')),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60']+(['-m','fast','stop'] if a=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start']),a+'-'+str(n),True)
def physical(n,oid):
 v=sql(n,'SELECT partdist.partwal_verify_prefix_inventory(%s::oid,0)',(oid,),False)[0][0]
 count=v['physical_max_plsn']
 data=sql(n,"SELECT p,orig_lsn::text,rmid,info,flags,gxid,encode(data,'hex') FROM generate_series(1,%s) p CROSS JOIN LATERAL partdist.partwal_read_record(%s::oid,p)",(count,oid),False)
 return {'inventory':v,'records':data}
try:
 if not resume:
  r['prepared_before']=sql(2,'SELECT gid,transaction FROM pg_prepared_xacts',autocommit=False)
  assert [x[0] for x in r['prepared_before']]==['r39_data_restore_lock']
  r['physical_before']={n:physical(n,o) for n,o in [(2,18038),(3,26215)]};save()
  for n in ports:ctl(n,'stop')
 elif not install_resume:
  # The old worker's loop-only SIGTERM cannot interrupt its prepared-lock
  # wait. Preserve the failed normal-stop evidence and explicitly record a
  # process-crash stop; do not resolve the prepared transaction to hide it.
  assert r['original_failure']=="AssertionError('stop-2')"
  run(['env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/'node2'),'-w','-t','60','-m','immediate','stop'],'crash-stop-2',True)
  r['process_crash_for_old_shutdown_deadlock']=True;save()
  for n in [3,47,49,51,57]:ctl(n,'stop')
 if install_resume:
  assert r['install_failure']=="AssertionError('install-partdist')"
 for n in ports:assert not (root/f'node{n}'/'postmaster.pid').exists(),('still running',n)
 for n,oid,g in ([] if install_resume else [(2,18038,102010),(3,26215,102011)]):
  target=out/f'failed-files-node{n}';target.mkdir()
  for p in list((root/f'node{n}').glob('pg_raft_*'+str(g)))+list((root/f'node{n}'/'pg_parwal'/str(oid)).glob('*')):
   if p.is_file() and p.stat().st_size<1024*1024:(target/p.name).write_bytes(p.read_bytes())
 if not install_resume:r['stopped_hashes']={n:{p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in (root/f'node{n}').iterdir() if p.is_file() and p.name.startswith('pg_raft_')} for n in ports};save()
 for name,base,files in [
  ('raft','/work/pg-raft-src-r39-prepare-recovery',['src/raft_consensus.c','src/pg_raft.c','include/pg_raft.h']),
  ('partdist','/work/pg-partdist-r39-maintenance',['src/wal/shard_fileset.c','src/dtx/dtx_coordinator.c'])]:
  src=pathlib.Path('/source')/('pg-raft-src' if name=='raft' else 'pg-partdist-src')
  for f in files:assert (src/f).read_bytes()==(pathlib.Path(base)/f).read_bytes(),f
  run(['make','-C',base,'install','PG_CONFIG='+pg+'/pg_config'],'install-'+name)
 for n in ports:ctl(n,'start')
 r['prepared_after']=sql(2,'SELECT gid,transaction FROM pg_prepared_xacts',autocommit=False)
 assert normalize(r['prepared_after'])==normalize(r['prepared_before']);save()
 deadline=time.monotonic()+180
 while True:
  status={}
  for n,g in [(2,102010),(3,102011)]:
   try:
    status[n]={'member':sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0],
               'state':sql(n,'SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=%s',(g,))[0]}
   except psycopg2.Error as e:status[n]={'error':e.pgcode,'message':e.diag.message_primary}
  r['data_status']=status;save()
  if all(v.get('member') and v['state'][0]=='leader' and v['state'][2]==v['state'][3]==v['state'][4] for v in status.values()):break
  assert time.monotonic()<deadline,status;time.sleep(3)
 r['restore_with_prepared']=sql(2,'SELECT partdist.pg_raft_restore_local_replicas()')
 r['prepared_preserved']=sql(2,'SELECT gid,transaction FROM pg_prepared_xacts',autocommit=False)
 assert normalize(r['prepared_preserved'])==normalize(r['prepared_before'])
 r['physical_after']={n:physical(n,o) for n,o in [(2,18038),(3,26215)]}
 for n in [2,3]:
  before=r['physical_before'][str(n) if resume else n]['records'];assert json.loads(json.dumps(r['physical_after'][n]['records'][:len(before)]))==json.loads(json.dumps(before)),(n,'physical prefix changed')
 r['vacu']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator')",autocommit=False)[0][0] for n in ports};assert set(r['vacu'].values())=={'on'}
 r['passed']=True;save();print(json.dumps({'passed':True,'data_status':r['data_status'],'prepared_preserved':r['prepared_preserved'],'evidence':str(out)},default=str))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}'/'server.log').read_bytes()[-100000:])
 raise
