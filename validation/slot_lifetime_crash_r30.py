#!/usr/bin/env python3
"""Hard-kill one SQL backend holding actual data-group pins in the disposable node.
PostgreSQL's own crash restart must discard all old contexts. Not power loss.
"""
import hashlib,json,os,pathlib,signal,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');node=root/'node2'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'slot-lifetime-crash-r30';out.mkdir(exist_ok=False)
r={'scope':'one backend SIGKILL and PostgreSQL crash recovery; read-only transaction with data-group pins; not a power failure or business-write test'}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def conn():
 c=psycopg2.connect(host='127.0.0.1',port=18733,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=3);c.autocommit=True;return c
def query(c,s,args=()):
 with c.cursor() as q:q.execute(s,args);return q.fetchall() if q.description else []
def snap(c):
 return {g:{'identity':query(c,'SELECT partdist.pg_raft_local_incarnation_status(%s)',(g,))[0][0], 'group':query(c,'SELECT state,current_term,last_log_index,commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id=%s',(g,))} for g in (102010,102012)}
a=None;b=None
try:
 a=conn();b=conn();assert query(b,'SELECT count(*) FROM pg_prepared_xacts')[0][0]==0
 r['before']=snap(b);r['postmaster']=(node/'postmaster.pid').read_text().splitlines()[0]
 r['data_files']={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in node.iterdir() if p.is_file() and (p.name.endswith('.102010') or p.name.endswith('.102012') or p.name.startswith('pg_raft_local_incarnation.'))}
 offset=(node/'server.log').stat().st_size
 query(a,'BEGIN');query(a,'SELECT count(*) FROM partdist.pg_raft_group_status()')
 r['held']={g:query(a,'SELECT partdist.pg_raft_group_lifetime_status(%s)',(g,))[0][0] for g in (102010,102012)}
 assert all(v['local_transaction_pin'] and v['holders']>=1 for v in r['held'].values())
 pid=query(a,'SELECT pg_backend_pid()')[0][0];r['killed_backend']=pid;save();os.kill(pid,signal.SIGKILL)
 a.close();a=None;b.close();b=None
 end=time.monotonic()+75;r['recovery_attempts']=[]
 while True:
  try:
   b=conn();query(b,'SET statement_timeout=10000');discovered=query(b,'SELECT partdist.pg_raft_restore_local_replicas()')[0][0]
   after=snap(b)
   if after==r['before']:break
   r['recovery_attempts'].append({'discovered':discovered,'after':after});b.close();b=None
  except psycopg2.Error as e:
   r['recovery_attempts'].append({'sqlstate':e.pgcode,'error':str(e).splitlines()[0]})
   if b:b.close();b=None
  save();assert time.monotonic()<end;time.sleep(.5)
 r['after']=after;r['discovered']=discovered
 assert (node/'postmaster.pid').read_text().splitlines()[0]==r['postmaster']
 with (node/'server.log').open('rb') as f:f.seek(offset);logs=f.read().decode(errors='replace')
 (out/'crash-recovery.log').write_text(logs)
 assert 'was terminated by signal 9' in logs and 'reinitializing' in logs,logs[-2000:]
 r['hashes_after']={name:hashlib.sha256((node/name).read_bytes()).hexdigest() for name in r['data_files']}
 assert r['data_files']==r['hashes_after']
 end=time.monotonic()+15
 while True:
  states={g:query(b,'SELECT partdist.pg_raft_group_lifetime_status(%s)',(g,))[0][0] for g in (102010,102012)}
  if all(v['holders']==0 and not v['local_transaction_pin'] for v in states.values()):break
  assert time.monotonic()<end,states;time.sleep(.05)
 r['released']=states;r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out),'killed_backend':pid,'discovered':discovered,'released':states}))
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if a:a.close()
 if b:b.close()
