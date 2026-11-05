"""Normal stop of only the seven marked disposable r129 fixture nodes."""
import json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/cleanup-business-migration-r127-r2/result.json').read_text()).get('error')
assert json.loads((root/'evidence/fresh-extension-r128-r4/result.json').read_text())['passed']
out=root/'evidence'/'quiesce-r129';out.mkdir(exist_ok=False);r={'steps':[]}
r['prepared']={};r['election_before']={}
for n,port in [(1,18732),(2,18733),(3,18734),(47,18747),(49,18749),(51,18751),(57,18757)]:
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=10,options='-c statement_timeout=15000 -c lock_timeout=1000')
 with c.cursor() as q:q.execute('SELECT gid,transaction FROM pg_prepared_xacts ORDER BY gid');r['prepared'][n]=q.fetchall();q.execute("SELECT current_setting('pg_raft.election_timeout_ms')");r['election_before'][n]=q.fetchone()[0]
 with c.cursor() as q:
  q.execute("SELECT pid,application_name,query FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active' AND (application_name IN ('shardpgctl','r128-populated-target') OR query LIKE 'SELECT partdist.restore_learner_baseline(%%' OR query LIKE 'SELECT partdist.pg_raft_group_admit_learner(%%' OR query LIKE 'SELECT partdist.pg_raft_group_import_learner(%%' OR query LIKE 'SELECT partdist.prepare_learner_storage(%%' OR query LIKE 'SELECT partdist.pg_raft_group_retire_removed(%%' OR query LIKE 'SELECT partdist.cleanup_retired_replica(%%')"); assert not q.fetchall(),'management operation still active'
  if n==49:
   q.execute("SELECT current_setting('shardpg.test_replica_cleanup_fault')"); assert q.fetchone()[0]=='0'
 c.rollback();c.close()
(root/'evidence/quiesce-r129/result.json').write_text(json.dumps(r,indent=2,default=str))

assert all(not rows for rows in r['prepared'].values())

try:
 for n in [1,2,3,47,49,51,57]:
  start=time.monotonic();p=subprocess.run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/('node47.pgpass' if n==47 else 'pgpass')),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60','-m','fast','stop'],capture_output=True,text=True,timeout=70)
  (out/f'stop-{n}.log').write_text(p.stdout+p.stderr);r['steps'].append({'node':n,'code':p.returncode,'seconds':time.monotonic()-start});(out/'result.json').write_text(json.dumps(r,indent=2));assert p.returncode==0,n
  print('stopped',n,flush=True)
 r['passed']=True
finally:(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
