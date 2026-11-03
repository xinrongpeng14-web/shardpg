#!/usr/bin/env python3
"""Actual SQL RLI read durability barrier, with narrow preload fault injection.
The before case demonstrates a missing synchronization attempt, not power loss.
"""
import hashlib,json,os,pathlib,socket,subprocess,sys
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');node=root/'node2';pg='/work/pg-install/bin';expected=sys.argv[1]
assert expected in ('before','after') and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/('rli-recovery-sync-r30-'+expected+'-r2');out.mkdir(exist_ok=False);os.chmod(out,0o777)
r={'expected':expected,'steps':[],'cases':[]};stopped=False;injected=False;trigger=None

def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def run(cmd,label):
 p=subprocess.run(cmd,text=True,capture_output=True,timeout=60);(out/(label+'.log')).write_text(p.stdout+p.stderr);r['steps'].append({'step':label,'code':p.returncode});save();assert p.returncode==0

def sql(s,args=()):
 global last_sql_pid
 c=psycopg2.connect(host='127.0.0.1',port=18733,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=5);c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute('SELECT pg_backend_pid()');last_sql_pid=q.fetchone()[0]
   q.execute('SET statement_timeout=10000');q.execute(s,args);return q.fetchall()
 finally:c.close()
def ctl(action,mode=None):
 global stopped,injected
 env=['PGPASSFILE='+str(root/'pgpass')]
 if mode:env+=['LD_PRELOAD='+str(out/'fault.so'),'SHARDPG_TEST_ISOLATED=1','SHARDPG_FAULT_TARGET='+str(node/'pg_raft_local_incarnation.witness'),'SHARDPG_FAULT_TRIGGER='+str(trigger),'SHARDPG_FAULT_HIT='+str(out/(mode+'.hit')),'SHARDPG_FAULT_MODE='+mode]
 cmd=['runuser','-u','postgres','--','env']+env+[pg+'/pg_ctl','-D',str(node),'-w','-t','45']
 cmd+=['-m','fast','stop'] if action=='stop' else ['-l',str(node/'server.log'),'start']
 run(cmd,f'{len(r["steps"]):02}-{action}');stopped=action=='stop'
 if action=='start':injected=mode is not None
try:
 r['identity_before']=sql('SELECT partdist.pg_raft_local_incarnation_status(102010)')[0][0]
 run(['cc','-shared','-fPIC','-Wall','-Wextra','-o',str(out/'fault.so'),'/source/pg-raft-src/test/hardstate_fault_inject.c','-ldl'],'build-injector')
 for mode in (['dir_fsync_existing'] if expected=='before' else ['fsync','dir_fsync_existing']):
  trigger=out/(mode+'.trigger');case={'mode':mode};r['cases'].append(case)
  ctl('stop');ctl('start',mode)
  assert sql('SELECT partdist.pg_raft_local_incarnation_status(102010)')[0][0]==r['identity_before']
  trigger.write_text('isolated existing-RLI sync failure\n');os.chmod(trigger,0o644)
  for name,q in [('status','SELECT partdist.pg_raft_local_incarnation_status(102010)'),('bootstrap','SELECT partdist.pg_raft_group_bootstrap_allocated(102010)')]:
   if expected=='before' and name=='bootstrap':continue
   try:
    result=sql(q)[0][0];case[name]={'result':result,'pid':last_sql_pid}
    assert expected=='before',(name,result)
   except psycopg2.Error as e:
    case[name]={'sqlstate':e.pgcode,'message':e.diag.message_primary,'pid':last_sql_pid};save()
    assert expected=='after' and e.pgcode=='58030',case[name]
  hit=out/(mode+'.hit');case['hit']=hit.read_text() if hit.exists() else None;save()
  for name in ('status',) if expected=='before' else ('status','bootstrap'):
   own_hits=[line for line in (case['hit'] or '').splitlines() if line.endswith('pid='+str(case[name]['pid']))]
   case[name]['own_hits']=own_hits
   if expected=='before':assert not own_hits,own_hits
   else:assert own_hits and all(line.startswith(mode+' ') for line in own_hits),case[name]
  save()
  trigger.unlink();ctl('stop');ctl('start')
  assert sql('SELECT partdist.pg_raft_local_incarnation_status(102010)')[0][0]==r['identity_before']
  assert sql('SELECT partdist.pg_raft_group_bootstrap_allocated(102010)')[0][0]['already_prepared']
 r['passed']=True;save();print(json.dumps({'expected':expected,'passed':True,'cases':r['cases'],'evidence':str(out)}))
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if trigger and trigger.exists():trigger.unlink()
 if injected:
  if not stopped:ctl('stop')
  ctl('start')
 elif stopped:ctl('start')
