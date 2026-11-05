"""Real VACU business commit held at shard verdict delivery, then process crash.
A three-voter configuration keeps one follower stopped during PREPARE,
independent durability and another participant crash/restart. Only the original
disposable fixture. Simulated delivery failure/ENOSPC and
pg_ctl immediate process shutdown are not a power-loss experiment.
"""
import fcntl,hashlib,json,pathlib,socket,struct,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
# The normal closure and new three-voter data admission must already pass.
# The controller may wait for those prerequisites; this file itself never
# starts a fault until their actual durable evidence reports success.
assert json.loads((root/'evidence/finish-migrations-resume-r395/result.json').read_text())['passed']
assert json.loads((root/'evidence/prepare-fault-replicas-r398/result.json').read_text())['passed']
out=root/'evidence/native-delivery-fault-r389';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'commands':[]};ports={1:18732,2:18733,3:18734,47:18747}
faulted=set();stopped=False;stopped_follower=False;driver=None
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def connect(n):
 c=psycopg2.connect(host='127.0.0.1',port=18763 if n==63 else ports[n],user='postgres',dbname='postgres',
  passfile=str(root/'pgpass'),connect_timeout=20,
  options='-c statement_timeout=300000 -c lock_timeout=3000',application_name='r389-native-delivery');c.autocommit=True;return c
def execute(c,n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:x['seconds']=time.time()-x['at'];save()
def sql(n,s,args=()):
 c=connect(n)
 try:return execute(c,n,s,args)
 finally:c.close()
def control(mode):
 command=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl',
  '-D',str(root/'node3'),'-w','-t','60']
 command+=['-m','immediate','stop'] if mode=='crash' else ['-l',str(root/'node3/server.log'),'start']
 p=subprocess.run(command,capture_output=True,text=True,timeout=90)
 (out/(mode+'-node3.log')).write_text(p.stdout+p.stderr)
 r['commands'].append({'command':command,'code':p.returncode});save();assert p.returncode==0
def follower_ctl(action):
 global stopped_follower
 command=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl',
  '-D',str(root/'node63'),'-w','-t','60']
 command+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node63/server.log'),'start']
 if action=='stop':stopped_follower=True
 p=subprocess.run(command,capture_output=True,text=True,timeout=90)
 (out/(action+'-follower63.log')).write_text(p.stdout+p.stderr)
 r['commands'].append({'command':command,'code':p.returncode});save();assert p.returncode==0
 if action=='start':stopped_follower=False
def set_fault(n,value):
 # Record before sending: a lost reply may already have changed the setting.
 faulted.add(n)
 sql(n,'ALTER SYSTEM SET shardpg.test_dtx_delivery_fault = '+str(value));sql(n,'SELECT pg_reload_conf()')
 deadline=time.monotonic()+60
 while sql(n,"SELECT current_setting('shardpg.test_dtx_delivery_fault')")!=[(str(value),)]:
  assert time.monotonic()<deadline,'fault configuration not observed';time.sleep(1)
def clear_fault(n):
 sql(n,'ALTER SYSTEM RESET shardpg.test_dtx_delivery_fault');sql(n,'SELECT pg_reload_conf()')
 deadline=time.monotonic()+60
 while sql(n,"SELECT current_setting('shardpg.test_dtx_delivery_fault')")!=[('0',)]:
  assert time.monotonic()<deadline,'fault configuration not cleared';time.sleep(1)
 faulted.discard(n)
def prepared(n):
 return sql(n,"SELECT gid,transaction::text FROM pg_prepared_xacts WHERE database=current_database() ORDER BY gid")
def prefix(n,g):
 from read_durable_prefix_r391 import prefix as read_prefix
 return read_prefix(root/f'node{n}',g,n,'1dd4d518-2667-43e5-848c-a9fed74262ae')

def wait_routes():
 end=time.monotonic()+900
 while True:
  try:
   members={g:{n:sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for n in (3,47)} for g in (102012,102013)}
   routes={n:{g:sql(n,'SELECT primary_node,primary_term FROM partdist.partition_map WHERE partition_id=%s::oid',(g,))[0] for g in members} for n in ports}
   ok=all(rs==routes[1] for rs in routes.values())
   for g,ms in members.items():
    leaders=[n for n,m in ms.items() if m['role']=='leader']
    ok=ok and len(leaders)==1
    if len(leaders)==1:
     leader=leaders[0];term=ms[leader]['current_term']
     ok=ok and routes[1][g]==(leader,term) and all(m['leader_node']==leader and m['current_term']==term and m['last_applied']==m['journal_commit_index']==m['last_log_index'] for m in ms.values())
   r.setdefault('route_observations',[]).append({'members':members,'routes':routes});save()
   if ok:return
  except psycopg2.Error as e:
   if e.pgcode not in (None,'55000','55P03','57014','08006'):raise
  assert time.monotonic()<end,'actual post-recovery leaders and routes have not converged'
  time.sleep(5)

try:
 deadline=time.monotonic()+300
 while True:
  initial={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)")[0] for n in ports}
  assert all(v[0]=='on' for v in initial.values())
  r['initial']=initial;save()
  if all(v==('on',0,0,0) for v in initial.values()):break
  assert time.monotonic()<deadline,'prior transaction cleanup remains pending';time.sleep(3)
 for n in (3,47):
  assert sql(n,"SELECT current_setting('shardpg.test_dtx_delivery_fault')")==[('0',)]
  assert sql(n,"SELECT count(*) FROM pg_file_settings WHERE name='shardpg.test_dtx_delivery_fault'")==[(0,)]
 # Startup and the real migration transfers can leave both groups on one
 # leader. Arrange the required two-participant scenario with the ordinary
 # verified transfer protocol; never patch the route or election metadata.
 r['participant_transfers']={}
 for g,target in ((102012,3),(102013,47)):
  end=time.monotonic()+600
  while True:
   try:
    current=sql(1,'SELECT partdist.group_leader_now(%s,ARRAY[3,47,63])',(g,))[0][0]
    assert current in (3,47,63)
    if current!=target:
     proof=sql(current,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
     answer=sql(current,'SELECT partdist.pg_raft_group_transfer_leader(%s,%s,90000)',(g,target))[0][0]
     r['participant_transfers'][g]={'from':current,'to':target,'proof':proof,'result':answer};save()
    observed=sql(target,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0]
    if observed['role']=='leader':break
   except psycopg2.Error as e:
    if e.pgcode not in ('55000','55P03','57014','08006'):raise
   assert time.monotonic()<end,'ordinary participant leader transfer did not converge'
   time.sleep(3)
 wait_routes()
 r['routes']={g:sql(1,'SELECT primary_node FROM partdist.partition_map WHERE partition_id=%s::oid',(g,))[0][0] for g in (102012,102013)}
 assert set(r['routes'].values())=={3,47}
 pairs=sql(1,"SELECT i,get_shard_id_for_distribution_column('public.r29_witness_probe'::regclass,i::bigint) FROM generate_series(3890001,3890040) i")
 chosen={g:next(i for i,shard in pairs if shard==g) for g in r['routes']};r['chosen']=chosen
 payload={g:''.join(hashlib.sha256(f'r389:{g}:{i}'.encode()).hexdigest() for i in range(4)) for g in chosen}
 expected=sorted((chosen[g],256,hashlib.md5(payload[g].encode()).hexdigest()) for g in chosen);r['expected']=expected;save()
 r['three_voter_proofs']={}
 for g,n in r['routes'].items():
  proof=sql(n,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
  assert proof['state']=='voting_replicas_verified' and proof['committed_voters']==[3,47,63]
  r['three_voter_proofs'][g]=proof;save()
 follower_ctl('stop');r['one_follower_unavailable_during_prepare']=True;save()
 for n in (3,47):set_fault(n,1)
 driver=connect(1);execute(driver,1,'BEGIN')
 for g,i in chosen.items():
  assert execute(driver,1,'SELECT count(*) FROM public.r29_witness_probe WHERE id=%s',(i,))==[(0,)]
  execute(driver,1,'INSERT INTO public.r29_witness_probe(id,payload) VALUES(%s,%s)',(i,payload[g]))
 # Never retry this COMMIT as a new business transaction after a lost reply.
 execute(driver,1,'COMMIT');r['client_commit_returned']=True;save();driver.close();driver=None
 r['prepared_before']={n:prepared(n) for n in (3,47)}
 assert all(len(x)==1 for x in r['prepared_before'].values()),'real participant PREPARE not retained'
 gids=[x[0][0] for x in r['prepared_before'].values()]
 assert all(g.startswith('shardpg_fc_') for g in gids)
 ids={(int(g.split('_')[2]),int(g.split('_')[3])) for g in gids};assert len(ids)==1
 dtxid,coord=next(iter(ids));r['dtxid']=dtxid;r['coordinator']=coord
 leader=r['routes'][coord]
 canonical=sql(leader,'SELECT * FROM partdist.dtx_peek(%s,%s)',(coord,dtxid));assert len(canonical)==1 and canonical[0][0]==1 and canonical[0][1]>0
 r['decision']=canonical;save()
 for n in (3,47):
  r.setdefault('recover_false',{})[n]=sql(n,'SELECT partdist.dtx_recover_prepared(0)')
  assert prepared(n)==r['prepared_before'][n]
  assert sql(n,'SELECT partdist.dtx_pending_exists(%s)',(dtxid,))==[(True,)]
 for n in (3,47):set_fault(n,2)
 for n in (3,47):
  # The production guard must roll back its internal SQL subtransaction,
  # retain PREPARE, and leave this connection usable after the caught error.
  c=connect(n)
  try:
   pid=execute(c,n,'SELECT pg_backend_pid()')[0][0]
   log=root/f'node{n}/server.log';offset=log.stat().st_size;deadline=time.monotonic()+300
   while True:
    execute(c,n,'SELECT partdist.dtx_recover_prepared(0)')
    assert execute(c,n,'SELECT 1')==[(1,)]
    with log.open('rb') as f:f.seek(offset);observed=f.read().decode(errors='replace')
    hit=[line for line in observed.splitlines() if f'[{pid}]' in line and 'verdict delivery failed; retaining native prepared' in line and 'disposable test' in line]
    if hit:
     r.setdefault('native_error_guard_hits',{})[n]=hit;save();break
    assert time.monotonic()<deadline,'native recovery never reached the injected delivery failure'
    time.sleep(3)
  finally:c.close()
  assert prepared(n)==r['prepared_before'][n]
 r['prefix_before']={f'{n}:{g}':prefix(n,g) for n in (3,47) for g in (102012,102013)};save()
 stopped=True;control('crash')
 control('restart');stopped=False
 assert prepared(3)==r['prepared_before'][3]
 assert sql(3,'SELECT partdist.dtx_pending_exists(%s)',(dtxid,))==[(True,)]
 for key,old in r['prefix_before'].items():
  n,g=map(int,key.split(':'));new=prefix(n,g)
  assert new['commit']>=old['commit'] and all(new['entries'][i]==v for i,v in old['entries'].items()),key
 r['prepared_crash_recovery_preserved']=True;save()
 for n in (3,47):clear_fault(n)
 deadline=time.monotonic()+900
 while True:
  state={n:sql(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)")[0] for n in ports}
  r['cleanup']=state;save()
  if all(v==(0,0,0) for v in state.values()):break
  assert time.monotonic()<deadline,'original committed transaction did not finish after restoring delivery';time.sleep(5)
 wait_routes()
 rows=sql(1,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id',(list(chosen.values()),))
 assert rows==expected;r['business_after']=rows
 for n in (3,47):assert sql(n,'SELECT * FROM partdist.dtx_peek(%s,%s)',(coord,dtxid))==canonical
 follower_ctl('start')
 # Restoring the stopped follower is not sufficient: verify its actual
 # durable/physical catch-up against both committed groups before PASS.
 r['restored_voter_proofs']={}
 for g in (102012,102013):
  end=time.monotonic()+1200
  while True:
   try:
    current=sql(1,'SELECT partdist.group_leader_now(%s,ARRAY[3,47,63])',(g,))[0][0]
    proof=sql(current,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
    assert proof['committed_voters']==[3,47,63]
    r['restored_voter_proofs'][g]=proof;save();break
   except psycopg2.Error as e:
    if e.pgcode not in (None,'55000','55P03','57014','08006'):raise
    assert time.monotonic()<end,'restored voter not yet recoverable';time.sleep(5)
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if driver:driver.close()
 if stopped:
  try:control('restart');stopped=False
  except BaseException as e:r['restore_start_error']=repr(e);save()
 if stopped_follower:
  try:follower_ctl('start')
  except BaseException as e:r['restore_follower_error']=repr(e);save()
 for n in sorted(faulted):
  try:clear_fault(n)
  except BaseException as e:r.setdefault('restore_fault_errors',{})[n]=repr(e);save()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-200000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
