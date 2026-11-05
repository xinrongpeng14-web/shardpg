"""Normal stop of only the seven marked disposable r85 fixture nodes."""
import json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
previous=json.loads((root/'evidence/voting-replicas-r80-r2/result.json').read_text());assert previous['passed']
assert json.loads((root/'evidence/data-learner-invitation-r50/result.json').read_text())['passed']
assert json.loads((root/'evidence/follower-apply-lock-r50-r2/result.json').read_text())['passed']
out=root/'evidence'/'quiesce-r85';out.mkdir(exist_ok=False);r={'steps':[]}
r['prepared']={};r['election_before']={}
for n,port in [(1,18732),(2,18733),(3,18734),(47,18747),(49,18749),(51,18751),(57,18757)]:
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=10,options='-c statement_timeout=15000 -c lock_timeout=1000')
 with c.cursor() as q:q.execute('SELECT gid,transaction FROM pg_prepared_xacts ORDER BY gid');r['prepared'][n]=q.fetchall();q.execute("SELECT current_setting('pg_raft.election_timeout_ms')");r['election_before'][n]=q.fetchone()[0]
 c.rollback();c.close()
(root/'evidence/quiesce-r85/result.json').write_text(json.dumps(r,indent=2,default=str))

assert all(not rows for rows in r['prepared'].values())
try:
 for n in [1,2,3,47,49,51,57]:
  start=time.monotonic();p=subprocess.run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/('node47.pgpass' if n==47 else 'pgpass')),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','60','-m','fast','stop'],capture_output=True,text=True,timeout=70)
  (out/f'stop-{n}.log').write_text(p.stdout+p.stderr);r['steps'].append({'node':n,'code':p.returncode,'seconds':time.monotonic()-start});(out/'result.json').write_text(json.dumps(r,indent=2));assert p.returncode==0,n
  print('stopped',n,flush=True)
 # Only these stopped disposable PGDATAs; retain earlier configuration text.
 for n in [1,2,3,47,49,51,57]:
  assert not (root/f'node{n}/postmaster.pid').exists()
  config=root/f'node{n}/postgresql.auto.conf'
  old=config.read_text();marker='# r85 disposable 7-instance/2-CPU timing diagnostic'
  assert marker not in old
  with config.open('a') as f:
   f.write("\n"+marker+"\npg_raft.election_timeout_ms = '30000'\n");f.flush();__import__('os').fsync(f.fileno())
 r['election_after']=30000;r['passed']=True
finally:(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
