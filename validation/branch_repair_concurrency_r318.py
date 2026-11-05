"""Real backend serialization of original-terminal repair, without replaying a
business write or changing a decision. Requires the matching r314 C + SQL
installation. Cancellation and backend exit are process tests, not power loss.
"""
import json,pathlib,socket,threading,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/build-r314/result.json').read_text())['passed']
assert json.loads((root/'evidence/upgrade-recovery-r333/result.json').read_text())['passed']
ports={1:18732,3:18734,47:18747,51:18751}
out=root/'evidence/branch-repair-concurrency-r318';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]};connections=[];holder=None;thread=None;mu=threading.RLock()
def save():
 with mu:
  p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def connect(n,label):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],dbname='postgres',user='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r318-'+label);c.autocommit=True;connections.append(c);return c
def sql(c,s,args=()):
 x={'application':c.info.parameter_status('application_name'),'sql':s,'args':args,'at':time.time()}
 with mu:r['calls'].append(x);save()
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);rows=q.fetchall() if q.description else None
  with mu:x['rows']=rows
  return rows
 except psycopg2.Error as e:
  with mu:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
  raise
 finally:
  with mu:x['seconds']=time.time()-x['at'];save()
def hold(c):
 try:sql(c,'SELECT partdist.dtx_assert_standalone_recovery(102013::bigint),pg_sleep(25)')
 except psycopg2.Error:pass # cancellation / exit is asserted by the main thread
try:
 management=connect(1,'coordinator-observer')
 leader=sql(management,'SELECT partdist.group_leader_now(102013,ARRAY[3,47,51])')[0][0];assert leader in (3,47,51)
 observer=connect(leader,'observer');contender=connect(leader,'contender')
 assert sql(observer,"SELECT to_regprocedure('partdist.dtx_assert_standalone_recovery(bigint)') IS NOT NULL")==[(True,)],'matching lock SQL is not installed; do not run against older C'
 markers="SELECT plsn,info,record_hex FROM partdist.pg_raft_group_committed_writer_records(102013,0,partdist.pg_raft_group_committed_plsn(102013),1407374883678733) WHERE flags=2 ORDER BY plsn"
 before=sql(observer,markers);r['original_markers_before']=before;save()
 assert sql(observer,'SELECT * FROM partdist.dtx_peek(102012,114689)')==[(1,3400009)]
 for mode in ('cancel','terminate'):
  # A normal post-restart recovery worker may own this same group lock.
  # Wait for it to finish; never terminate it to manufacture a test slot.
  end=time.monotonic()+900
  while True:
   holder=connect(leader,'holder-'+mode);pid=sql(holder,'SELECT pg_backend_pid()')[0][0]
   thread=threading.Thread(target=hold,args=(holder,));thread.start()
   locked=False
   while thread.is_alive():
    locked=sql(observer,"SELECT EXISTS(SELECT FROM pg_locks WHERE pid=%s AND locktype='advisory' AND classid=0 AND objid=102013 AND objsubid=21330 AND mode='ExclusiveLock' AND granted)",(pid,))[0][0]
    if locked:break
    assert time.monotonic()<end,'actual recovery lock unavailable';time.sleep(.1)
   if locked:break
   thread.join();holder.close();holder=None;thread=None
   with mu:
    own=[x for x in r['calls'] if x['application']=='r318-holder-'+mode and x['sql'].startswith('SELECT partdist.dtx_assert')]
    assert own and own[-1].get('error',{}).get('code')=='55P03',own[-1:]
   assert time.monotonic()<end,'normal recovery still owns the group';time.sleep(5)
  try:
   sql(contender,'SELECT partdist.repair_branch_terminal(102013,65536,3400008)');raise AssertionError('same-group repair was not serialized')
  except psycopg2.Error as e:assert e.pgcode=='55P03'
  # A different group uses an independent recovery lock, with no identity or
  # decision mutation from this guard-only statement.
  sql(contender,'SELECT partdist.dtx_assert_standalone_recovery(102012::bigint)')
  if mode=='cancel':holder.cancel()
  else:assert sql(observer,'SELECT pg_terminate_backend(%s)',(pid,))==[(True,)]
  thread.join(15);assert not thread.is_alive()
  assert not sql(observer,"SELECT EXISTS(SELECT FROM pg_locks WHERE pid=%s AND locktype='advisory' AND classid=0 AND objid=102013 AND objsubid=21330 AND granted)",(pid,))[0][0]
  result=sql(contender,'SELECT partdist.repair_branch_terminal(102013,65536,3400008)')[0][0]
  assert result['state']=='original_terminal_already_verified' and result['commit_ts']==3400009 and result['physical_writer']==1407374883678733
  assert sql(observer,markers)==before
  r[mode+'_release_and_retry']=True;save();holder.close();holder=None;thread=None
 sql(contender,'BEGIN')
 try:
  sql(contender,'SELECT partdist.dtx_assert_standalone_recovery(102013::bigint)');raise AssertionError('business transaction block accepted')
 except psycopg2.Error as e:assert e.pgcode=='25001'
 finally:sql(contender,'ROLLBACK')
 assert sql(observer,'SELECT * FROM partdist.dtx_peek(102012,114689)')==[(1,3400009)]
 r['transaction_block_rejected']=True;r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if holder and not holder.closed:holder.cancel()
 if thread:thread.join(30)
 for c in connections:c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
