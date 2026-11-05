"""Install r41 projection isolation and handover error fix; preserve original RDL and PREPARE."""
import json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'upgrade-projection-r41';out.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757};admitted=[1,2,3,49,51,57]
r={'scope':__doc__,'steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=(),autocommit=True):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=15,options='-c statement_timeout=20000 -c lock_timeout=2000',application_name='r41-upgrade-verifier');c.autocommit=autocommit
 try:
  with c.cursor() as q:q.execute(s,args);return q.fetchall()
 finally:c.close()
def run(args,label,postgres=False):
 start=time.monotonic();p=subprocess.run((['runuser','-u','postgres','--'] if postgres else [])+args,capture_output=True,text=True,timeout=180)
 (out/(label+'.log')).write_text(p.stdout+p.stderr);r['steps'].append({'label':label,'code':p.returncode,'seconds':time.monotonic()-start});save();assert p.returncode==0,label;return p.stdout
def ctl(n,a):
 run(['env','PGPASSFILE='+str(root/('node47.pgpass' if n==47 else 'pgpass')),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60']+(['-m','fast','stop'] if a=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start']),a+'-'+str(n),True)
try:
 r['before']=json.loads((root/'evidence'/'upgrade-apply-r40'/'later-diagnostic.json').read_text())
 r['stop_evidence']=json.loads((root/'evidence'/'quiesce-r41'/'result.json').read_text())
 assert r['stop_evidence']['passed']
 r['prepared_before']=r['stop_evidence']['prepared']
 for n in ports:assert not (root/f'node{n}'/'postmaster.pid').exists(),n
 save()
 r['offline']={n:json.loads(run(['/work/inspect-control-config-r40',str(root/f'node{n}'),'153'],'offline-control-'+str(n))) for n in admitted}
 assert all(v['phase']==1 for v in r['offline'].values())
 assert pathlib.Path('/source/pg-raft-src/src/raft_consensus.c').read_bytes()==pathlib.Path('/work/pg-raft-src-r41-projection/src/raft_consensus.c').read_bytes()
 run(['make','-C','/work/pg-raft-src-r41-projection','install','PG_CONFIG='+pg+'/pg_config'],'install-raft-r41')
 assert pathlib.Path('/source/pg-partdist-src/src/wal/shard_fileset.c').read_bytes()==pathlib.Path('/work/pg-partdist-r41-handover/src/wal/shard_fileset.c').read_bytes()
 run(['make','-C','/work/pg-partdist-r41-handover','install','PG_CONFIG='+pg+'/pg_config'],'install-partdist-r41')
 for n in ports:ctl(n,'start')
 deadline=time.monotonic()+300;stable_since=None
 while True:
  try:
   states={n:sql(n,'SELECT group_id,state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id IN (0,102010,102011)') for n in admitted}
   control=[next(x for x in states[n] if x[0]==0) for n in admitted]
   data=[next(x for x in states[n] if x[0]==g) for n,g in [(2,102010),(3,102011)]]
   good=sum(x[1]=='leader' for x in control)==1 and len({x[3] for x in control})==1 and all(x[3]==x[4]==x[5] for x in control+data) and all(x[1]=='leader' for x in data)
   r['states']=states;r.pop('transient_error',None)
  except psycopg2.Error as e:good=False;r['transient_error']={'code':e.pgcode,'message':e.diag.message_primary}
  save()
  if good:
   if stable_since is None:stable_since=time.monotonic()
   if time.monotonic()-stable_since>=20:break
  else:stable_since=None
  assert time.monotonic()<deadline,r;time.sleep(3)
 r['memberships']={n:sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in admitted}
 assert all(v['committed_voters']==[1,2,3] and v['phase']=='stable' for v in r['memberships'].values())
 r['prepared_after']=sql(2,'SELECT gid,transaction FROM pg_prepared_xacts',autocommit=False);assert json.loads(json.dumps(r['prepared_after']))==r['prepared_before']
 r['vacu']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator')",autocommit=False)[0][0] for n in ports};assert set(r['vacu'].values())=={'on'}
 r['passed']=True;save();print(json.dumps({'passed':True,'states':r['states'],'prepared_after':r['prepared_after'],'evidence':str(out)},default=str))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}'/'server.log').read_bytes()[-100000:])
 raise
