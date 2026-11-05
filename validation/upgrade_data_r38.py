"""Upgrade only the marked disposable seven-node fixture, retaining dynamic config."""
import hashlib,json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757};admitted=[1,2,3,49,51,57]
out=root/'evidence'/'upgrade-data-r38';out.mkdir(exist_ok=False)
r={'scope':'disposable fixture binary upgrade; preserve actual dynamic membership','steps':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def run(args,label,postgres=False):
 p=subprocess.run((['runuser','-u','postgres','--'] if postgres else [])+args,capture_output=True,text=True,timeout=180)
 (out/(label+'.log')).write_text(p.stdout+p.stderr);r['steps'].append({'label':label,'code':p.returncode});save();assert p.returncode==0,label

def sql(n,s):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=10);c.autocommit=True
 try:
  with c.cursor() as q:q.execute('SET statement_timeout=15000');q.execute(s);return q.fetchall()
 finally:c.close()
def ctl(n,a):
 run(['env','PGPASSFILE='+str(root/('node47.pgpass' if n==47 else 'pgpass')),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60']+
     (['-m','fast','stop'] if a=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start']),a+'-'+str(n),True)
fields=['cluster_uuid','generation','phase','config_index','config_term','committed_voters','committed_new_voters','learners','local_voter']
try:
 r['before']={n:sql(n,'SELECT partdist.pg_raft_node_identity_status(),partdist.pg_raft_membership_status(0)')[0] for n in ports};save()
 for n in ports:ctl(n,'stop')
 r['hashes']={n:{p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in (root/f'node{n}').iterdir() if p.is_file() and p.name.startswith('pg_raft_')} for n in ports};save()
 run(['make','-C','/work/pg-raft-src-r38-data-admission','install','PG_CONFIG='+pg+'/pg_config'],'install-r38')
 for n in ports:ctl(n,'start')
 r['admission_api_install']={n:sql(n,"SET shardpg.first_shard_coordinator=off;"+pathlib.Path('/source/pg-raft-src/sql/data_group_admission.sql').read_text()+"SELECT true")[0][0] for n in ports}
 assert all(r['admission_api_install'].values())

 deadline=time.monotonic()+120
 while True:
  after={n:sql(n,'SELECT partdist.pg_raft_node_identity_status(),partdist.pg_raft_membership_status(0)')[0] for n in ports}
  states={n:sql(n,'SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')[0] for n in admitted}
  if sum(v[0]=='leader' for v in states.values())==1 and all(v[2]==v[3]==v[4] for v in states.values()) and len({v[2] for v in states.values()})==1:break
  assert time.monotonic()<deadline,states;time.sleep(.5)
 for n in ports:
  for f in ['node_id','system_identifier','incarnation','cluster_uuid','state']:assert r['before'][n][0][f]==after[n][0][f],(n,f)
 for n in admitted:
  for f in fields:assert r['before'][n][1][f]==after[n][1][f],(n,f)
 r['after']=after;r['states']=states
 r['business_gucs']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports}
 assert all(v==('on',0) for v in r['business_gucs'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'states':states,'evidence':str(out)}))
except BaseException as e:r['error']=repr(e);save();raise
