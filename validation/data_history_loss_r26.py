#!/usr/bin/env python3
"""Partial file-loss on a real prepared nonvoting data replica; no voter-safety claim."""
import hashlib,json,os,pathlib,socket,subprocess
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin';gid=102010;n=2
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'data-history-loss-r26';out.mkdir(exist_ok=False)
node=root/'node2';report={'scope':'real empty nonvoting replica partial HS/seen loss; not data election or general rejoin proof','steps':[]};parked=[];stopped=False

def save():(out/'result.json').write_text(json.dumps(report,indent=2,default=str))
def syncdir(p):
 fd=os.open(p,os.O_RDONLY|os.O_DIRECTORY)
 try:os.fsync(fd)
 finally:os.close(fd)
def sql(n,s,args=()):
 c=psycopg2.connect(host='127.0.0.1',port={1:18732,2:18733,3:18734}[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=5);c.autocommit=True
 try:
  with c.cursor() as q:q.execute('SET statement_timeout=15000');q.execute(s,args);return q.fetchall()
 finally:c.close()
def ctl(action):
 global stopped
 cmd=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(node),'-w','-t','45']
 cmd+=['-m','fast','stop'] if action=='stop' else ['-l',str(node/'server.log'),'start']
 p=subprocess.run(cmd,text=True,capture_output=True,timeout=50);label=f'{len(report["steps"]):02}-{action}';(out/(label+'.log')).write_text(p.stdout+p.stderr);report['steps'].append({'step':label,'code':p.returncode});save();assert p.returncode==0;stopped=action=='stop'
def identity(node_id,group):return sql(node_id,'SELECT partdist.pg_raft_local_incarnation_status(%s)',(group,))[0][0]
try:
 report['before']=identity(2,gid);report['other_before']=identity(3,102011);assert report['before']['state']=='active'
 assert sql(2,'SELECT partdist.pg_raft_group_bootstrap_allocated(%s)',(gid,))[0][0]['already_prepared'] is True
 ctl('stop')
 report['removed_hashes']={}
 for name in [f'pg_raft_hardstate.{gid}',f'pg_raft_seen.{gid}']:
  source=node/name;target=out/(name+'.parked');assert source.is_file() and not target.exists();report['removed_hashes'][name]=hashlib.sha256(source.read_bytes()).hexdigest();source.rename(target);parked.append((source,target))
 syncdir(node);syncdir(out);save();ctl('start')
 report['discovered']=sql(2,'SELECT partdist.pg_raft_restore_local_replicas()')[0][0]
 report['status']=sql(2,'SELECT state,current_term,last_log_index,commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id=%s',(gid,))
 assert report['discovered']==0 and report['status']==[]
 try:sql(2,'SELECT partdist.pg_raft_group_bootstrap_allocated(%s)',(gid,));raise AssertionError('lost ACTIVE history was reinitialized')
 except psycopg2.Error as e:report['bootstrap_sqlstate']=e.pgcode;report['message']=e.diag.message_primary;assert e.pgcode=='XX001'
 assert all(not p.exists() for p,_ in parked)
 assert identity(2,gid)==report['before'];assert identity(3,102011)==report['other_before']
 report['no_recreation']=True;save()
 ctl('stop')
 for source,target in parked:
  assert not source.exists() and hashlib.sha256(target.read_bytes()).hexdigest()==report['removed_hashes'][source.name];target.rename(source)
 parked.clear();syncdir(node);syncdir(out);ctl('start')
 report['recovered']=sql(2,'SELECT partdist.pg_raft_group_bootstrap_allocated(%s)',(gid,))[0][0]
 assert report['recovered']['already_prepared'] is True
 assert identity(2,gid)==report['before'] and identity(3,102011)==report['other_before']
 report['passed']=True;save();print(json.dumps(report))
except BaseException as e:report['error']=repr(e);save();raise
finally:
 if parked:
  if not stopped:ctl('stop')
  for source,target in parked:
   if source.exists():raise RuntimeError('unexpected replacement history; preserving all evidence, node remains stopped')
   target.rename(source)
  syncdir(node);syncdir(out);parked.clear()
 if stopped:ctl('start')
