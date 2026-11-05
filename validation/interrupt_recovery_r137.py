"""End only our read-only recovery observer to apply identified retirement
prefix latency repair. No database process/transaction is killed. Preserve
this incomplete acceptance and all observations instead of claiming success.
"""
import json,os,pathlib,signal,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
p=root/'evidence/upgrade-outcomes-r137/result.json';r=json.loads(p.read_text())
assert not r.get('passed') and not r.get('error')
assert len(r['sql_installed'])==14 and all(s['code']==0 for s in r['steps'])
assert r.get('memberships_after') and all(m['phase']=='stable' for m in r['memberships_after'].values())
assert not any(m['role']=='leader' for k,m in r['memberships_after'].items() if k.endswith(':0'))
out=root/'evidence/recovery-observation-interrupted-r137';out.mkdir(exist_ok=False)
record={'scope':__doc__,'at':time.time(),'observations':r['memberships_after'],'original_result_sha256':__import__('hashlib').sha256(p.read_bytes()).hexdigest(),'runner_pids':[]}
for d in pathlib.Path('/proc').iterdir():
 if not d.name.isdigit():continue
 try:cmd=(d/'cmdline').read_bytes().split(b'\0')
 except (FileNotFoundError,PermissionError):continue
 if cmd[:2]==[b'python3',b'/source/validation/upgrade_outcomes_r137.py']:record['runner_pids'].append(int(d.name))
assert len(record['runner_pids'])==1
# Stopping the observer's client closes only its read-only connection. Its
# previous installation/start steps were already independently completed.
os.kill(record['runner_pids'][0],signal.SIGTERM)
for n,port in ((1,18732),(2,18733),(3,18734),(51,18751),(57,18757)):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=30000');c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute("SELECT pid,query FROM pg_stat_activity WHERE application_name='r137-recovery' AND state='active'")
   for pid,query in q.fetchall():
    assert query.startswith('SELECT partdist.pg_raft_membership_status('),query
    q.execute('SELECT pg_cancel_backend(%s)',(pid,));record.setdefault('observer_queries_cancelled',[]).append([n,pid,q.fetchone()[0]])
 finally:c.close()
for n in (1,2,3,51):
 log=root/f'node{n}/server.log'
 with log.open('rb') as f:f.seek(max(0,log.stat().st_size-200000));(out/f'node{n}.log').write_bytes(f.read())
record['verification_incomplete']=True
(out/'result.json').write_text(json.dumps(record,indent=2))
print(json.dumps({'verification_incomplete':True,'evidence':str(out)}))
