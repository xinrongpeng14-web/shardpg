"""Real initial data-group restarts and PREPARE lock lifecycle, no business writes."""
import json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin';gid=102010
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'data-restart-prepare-r41';out.mkdir(exist_ok=False)
r={'scope':__doc__,'commands':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(s,args=(),autocommit=True):
 c=psycopg2.connect(host='127.0.0.1',port=18733,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=15000 -c lock_timeout=2000',application_name='r41-prepare-restart');c.autocommit=autocommit
 try:
  with c.cursor() as q:q.execute(s,args);return q.fetchall() if q.description else None
 finally:c.close()
def ctl(a,label):
 start=time.monotonic()
 p=subprocess.run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/'node2'),'-w','-t','30']+(['-m','fast','stop'] if a=='stop' else ['-l',str(root/'node2'/'server.log'),'start']),capture_output=True,text=True,timeout=40)
 (out/(label+'.log')).write_text(p.stdout+p.stderr);r['commands'].append({'label':label,'mode':'fast' if a=='stop' else 'start','seconds':time.monotonic()-start,'code':p.returncode});save();assert p.returncode==0,label
def ready():
 deadline=time.monotonic()+150
 while True:
  try:
   m=sql('SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0]
   s=sql('SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=%s',(gid,))[0]
   if m and m['committed_voters']==[2] and s[0]=='leader' and s[2]==s[3]==s[4]:return {'member':m,'state':s}
  except psycopg2.Error as e:m={'error':e.pgcode};s=None
  assert time.monotonic()<deadline,(m,s);time.sleep(2)
def prepare(name,mode):
 assert name in ['r39_data_commit_lock','r39_shutdown_lock'] and mode in ['ROW EXCLUSIVE','ACCESS EXCLUSIVE']
 sql('BEGIN; SET LOCAL citus.enable_manual_changes_to_shards=on; SET LOCAL citus.override_table_visibility=off; LOCK TABLE public.r29_witness_probe_102012 IN '+mode+" MODE; PREPARE TRANSACTION '"+name+"'")
try:
 r['before']=ready();floor=r['before']['member']['journal_commit_index'];save()
 assert sql('SELECT gid FROM pg_prepared_xacts',autocommit=False)==[('r39_data_restore_lock',)]
 ctl('stop','row-lock-stop');ctl('start','row-lock-start');r['row_lock_recovered']=ready()
 assert sql('SELECT gid FROM pg_prepared_xacts',autocommit=False)==[('r39_data_restore_lock',)]
 assert r['row_lock_recovered']['member']['journal_commit_index']>=floor
 sql("ROLLBACK PREPARED 'r39_data_restore_lock'");r['rollback_prepared']=True;save()
 prepare('r39_data_commit_lock','ROW EXCLUSIVE');ctl('stop','commit-lock-stop');ctl('start','commit-lock-start');r['commit_lock_recovered']=ready()
 assert sql('SELECT gid FROM pg_prepared_xacts',autocommit=False)==[('r39_data_commit_lock',)]
 sql("COMMIT PREPARED 'r39_data_commit_lock'");r['commit_prepared']=True;save()
 # A legitimate exclusive prepared lock still prevents relation inspection.
 # New worker lock timeout + normal SIGTERM must permit fast shutdown even
 # while that transaction remains unresolved. This is no data replay test.
 prepare('r39_shutdown_lock','ACCESS EXCLUSIVE');ctl('stop','exclusive-initial-stop');ctl('start','exclusive-start')
 time.sleep(4)
 r['exclusive_wait_observed']=sql("SELECT pid,backend_type,wait_event_type,wait_event FROM pg_stat_activity WHERE backend_type='pg_partdist asynchronous commit'",autocommit=False)
 save();ctl('stop','exclusive-blocked-fast-stop');ctl('start','exclusive-restart')
 sql("ROLLBACK PREPARED 'r39_shutdown_lock'");r['exclusive_resolved']=True
 r['after']=ready();r['pending']=sql('SELECT gid FROM pg_prepared_xacts',autocommit=False);assert r['pending']==[]
 r['admission_retry']=sql('SELECT partdist.pg_raft_group_admit_initial(%s)',(gid,))[0][0];assert r['admission_retry']['already_admitted']
 r['vacu']=sql("SELECT current_setting('shardpg.first_shard_coordinator')",autocommit=False)[0][0];assert r['vacu']=='on'
 r['passed']=True;save();print(json.dumps({'passed':True,'after':r['after'],'commands':r['commands'],'evidence':str(out)},default=str))
except BaseException as e:r['error']=repr(e);save();(out/'failure-node2.log').write_bytes((root/'node2'/'server.log').read_bytes()[-120000:]);raise
