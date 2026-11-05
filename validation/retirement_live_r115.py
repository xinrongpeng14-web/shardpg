"""Actual removed-copy retirement, holder drain, reply-loss and normal restart.
Only the already-removed node2/group102012 copy in the marked fixture is retired.
No table, ParWAL directory, hardstate, journal or baseline is deleted by this test.
This is a backend process exit, not power loss or the full migration acceptance.
"""
import hashlib,json,pathlib,socket,subprocess,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-schema-guards-r115-r2/result.json').read_text())['passed']
business=json.loads((root/'evidence/business-vacu-r115/result.json').read_text());assert business.get('passed') or business.get('error')
# Resolve unknown business before testing a lifecycle operation, even though
# the removed copy cannot be a current participant.
if not business.get('passed'):
 assert json.loads((root/'evidence/outcome-r115-before-retirement/result.json').read_text())['passed']
old=json.loads((root/'evidence/data-membership-r66-r2/result.json').read_text());request=old['requests']['remove']
out=root/'evidence/retirement-live-r115';out.mkdir(exist_ok=False)
r={'scope':__doc__,'removal_request':request,'calls':[]};blocker=None;stopped=False
ports={1:18732,2:18733,3:18734,49:18749,51:18751}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def connect(n,auto=True):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=120000 -c lock_timeout=2000',application_name='r115-retirement');c.autocommit=auto;return c
def execute(c,n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:x['seconds']=time.time()-x['at'];save()
def sql(n,s,args=(),auto=True):
 c=connect(n,auto)
 try:return execute(c,n,s,args)
 finally:c.close()
cmd='SELECT partdist.pg_raft_group_retire_removed(102012,%s::uuid)'
def retire(fault=False):
 c=connect(2)
 try:
  if fault:execute(c,2,'SET pg_raft.test_retirement_exit_after_sync=on')
  return execute(c,2,cmd,(request,))[0][0]
 finally:c.close()
def hashes():
 names=('pg_raft_durable_log.102012','pg_raft_hardstate.102012','pg_raft_seen.102012','pg_raft_initial_baseline.102012')
 return {n:hashlib.sha256((root/'node2'/n).read_bytes()).hexdigest() for n in names if (root/'node2'/n).exists()}
def ctl(action):
 global stopped
 args=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),'/work/pg-install/bin/pg_ctl','-D',str(root/'node2'),'-w','-t','60']
 args+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node2/server.log'),'start']
 p=subprocess.run(args,capture_output=True,text=True,timeout=75);(out/(action+'.log')).write_text(p.stdout+p.stderr);assert p.returncode==0
 stopped=action=='stop'
try:
 r['before']=sql(2,'SELECT partdist.pg_raft_membership_status(102012)')[0][0]
 assert r['before']['committed_voters']==[3,49] and not r['before']['local_voter'] and r['before']['role']=='follower'
 r['original_identity']=sql(2,'SELECT partdist.pg_raft_local_incarnation_status(102012)')[0][0]
 assert r['original_identity']['state']=='active'
 r['catalog_before']=sql(2,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')
 deadline=time.monotonic()+180
 while True:
  pending={n:sql(n,'SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count()') for n in ports}
  if all(v==[(0,0)] for v in pending.values()):break
  assert time.monotonic()<deadline,'transaction cleanup still pending; retirement not started';time.sleep(3)
 for n,req,auto,code in [(2,request,False,'25001'),(49,request,True,'55000'),(2,str(uuid.uuid4()),True,'55000')]:
  try:sql(n,cmd,(req,),auto);raise AssertionError('unsafe retirement accepted')
  except psycopg2.Error as e:assert e.pgcode==code
 blocker=connect(2,False);execute(blocker,2,'SELECT partdist.pg_raft_membership_status(102012)')
 r['draining']=retire();assert r['draining']['state']=='draining'
 assert sql(2,'SELECT partdist.pg_raft_local_incarnation_status(102012)')[0][0]['state']=='active'
 life=sql(2,'SELECT partdist.pg_raft_group_lifetime_status(102012)')[0][0]
 assert life['present'] and life['closing'] and life['holders']>=1
 blocker.rollback();blocker.close();blocker=None
 deadline=time.monotonic()+180
 while True:
  try:
   reply=retire(True)
   assert reply['state']=='draining','fault point returned an unexpected success'
  except psycopg2.Error as e:
   if e.pgcode not in (None,'08006','57P01','55P03'):raise
   ident=sql(2,'SELECT partdist.pg_raft_local_incarnation_status(102012)')[0][0]
   if ident['state']=='retired':r['reply_lost_identity']=ident;break
  assert time.monotonic()<deadline,'retirement could not drain or persist; keep original request and files';time.sleep(2)
 r['retry']=retire();assert r['retry']['state']=='retired' and r['retry']['history_retained']
 r['retired_identity']=sql(2,'SELECT partdist.pg_raft_local_incarnation_status(102012)')[0][0]
 assert r['retired_identity']['request_id']==request and r['retired_identity']['local_incarnation']==r['original_identity']['local_incarnation']
 assert not sql(2,'SELECT partdist.pg_raft_group_lifetime_status(102012)')[0][0]['present']
 r['retired_hashes']=hashes();assert len(r['retired_hashes'])>=3
 sender=sql(49,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
 target=sql(2,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
 c=connect(2)
 try:
  reply=execute(c,2,'SELECT partdist.pg_raft_peer_hello_v2(%s,%s,49,2,%s,%s,%s)',
   (psycopg2.Binary(uuid.UUID(sender['cluster_uuid']).bytes),[x['node_id'] for x in sender['genesis']],psycopg2.Binary((root/'node49/pg_raft_node_genesis').read_bytes()),sender['system_identifier'],psycopg2.Binary(uuid.UUID(sender['incarnation']).bytes)))[0][0]
  assert reply==f"2:{target['system_identifier']}:{target['incarnation']}"
  r['stale_vote']=execute(c,2,'SELECT partdist.pg_raft_rpc(%s)',(f"RV {r['before']['current_term']+100} 49 9999 9999 102012",))[0][0]
  r['stale_append']=execute(c,2,'SELECT partdist.pg_raft_append_entries(9999,49,0,0,0,NULL,NULL,NULL,NULL,102012,NULL)')[0][0]
  assert r['stale_vote']=='0 0' and r['stale_append']=='0 0'
 finally:c.close()
 assert hashes()==r['retired_hashes']
 ctl('stop');ctl('start')
 r['after_restart']=retire();assert r['after_restart']['state']=='retired'
 assert sql(2,'SELECT partdist.pg_raft_local_incarnation_status(102012)')[0][0]==r['retired_identity']
 assert not sql(2,'SELECT partdist.pg_raft_group_lifetime_status(102012)')[0][0]['present']
 assert hashes()==r['retired_hashes']
 assert sql(2,'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')==r['catalog_before']
 r['other_group']=sql(2,'SELECT partdist.pg_raft_membership_status(102010)')[0][0];assert r['other_group']['local_voter']
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save()
 for n in (2,49):
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
finally:
 if blocker:blocker.rollback();blocker.close()
 if stopped:ctl('start')
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
