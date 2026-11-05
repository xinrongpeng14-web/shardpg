"""Continue only the unfinished original warning reconciliation after r308's
unknown remote observation reply. Preserve completed proofs and archives, query
current outcomes first, then retry the same public recovery operations. Never
repeat the business transaction or the already verified terminal repair.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
previous=json.loads((root/'evidence/original-image-recovery-r308/result.json').read_text())
assert previous.get('error') and len(previous['images'])==3 and previous['recovered_follower']['local_recovery_verified']
assert previous['reconciliations']['47']['state']=='warning_reconciled'
assert previous['calls'][-1]['error']['code']=='08006'
assert json.loads((root/'evidence/upgrade-recovery-r307/result.json').read_text())['passed']
out=root/'evidence/reconciliation-resume-r320';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'reconciliations':{}};cs={};ports={3:18734,47:18747,51:18751};oids={3:26233,47:27054,51:18496}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  c=cs.get(n)
  if c is None or c.closed:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=240000 -c lock_timeout=2000',application_name='r320-reconcile-resume');c.autocommit=True;cs[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint}
  c=cs.pop(n,None)
  if c:c.close()
  raise
 finally:x['seconds']=time.time()-x['at'];save()
def retry(n,s,args=(),budget=1200):
 end=time.monotonic()+budget
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in (None,'55000','55P03','57014','08006','08001') or time.monotonic()>end:raise
   # No physical metadata edit or business transaction follows an unknown
   # reply. The exact idempotent product operation re-observes its own state.
   time.sleep(10)
try:
 r['warnings_before']={n:retry(n,'SELECT partdist.shard_divergence(%s::oid)',(oid,))[0][0] for n,oid in oids.items()}
 r['existing_archives']={n:[p.name for p in (root/f'node{n}/pg_parwal/{oid}').glob('reconciled_*.warning')] for n,oid in oids.items()};save()
 for n in ports:
  assert retry(n,'SELECT * FROM partdist.dtx_peek(102012,114689)')==[(1,3400009)]
  assert retry(n,'SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)')==[(0,0,0)]
 members={n:retry(n,'SELECT partdist.pg_raft_membership_status(102013)')[0][0] for n in ports}
 leaders=[n for n,m in members.items() if m['role']=='leader'];assert len(leaders)==1
 # Start with the current leader, which owns the ordinary automatic recovery
 # sweep; finish its local warning before asking a follower to corroborate it.
 # Every endpoint still performs full all-voter checks. No mutex/check disabled.
 order=leaders+[n for n in ports if n not in leaders];r['order']=order;save()
 for n in order:
  result=retry(n,'SELECT partdist.pg_raft_group_reconcile_handover_warning(102013)')[0][0]
  assert result['state'] in ('warning_reconciled','no_warning');r['reconciliations'][n]=result;save()
 for n,oid in oids.items():
  assert retry(n,'SELECT partdist.shard_divergence(%s::oid)',(oid,))==[(None,)]
  assert retry(n,'SELECT * FROM partdist.dtx_peek(102012,114689)')==[(1,3400009)]
  assert retry(n,'SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)')==[(0,0,0)]
  archives=[p.name for p in (root/f'node{n}/pg_parwal/{oid}').glob('reconciled_*.warning')]
  assert set(r['existing_archives'][n])<=set(archives);r.setdefault('archives_after',{})[n]=archives;save()
 members={n:retry(n,'SELECT partdist.pg_raft_membership_status(102013)')[0][0] for n in ports}
 leaders=[n for n,m in members.items() if m['role']=='leader'];assert len(leaders)==1
 r['voters_verified']=retry(leaders[0],'SELECT partdist.pg_raft_group_verify_replicas(102013)')[0][0]
 assert r['voters_verified']['state']=='voting_replicas_verified' and r['voters_verified']['committed_voters']==[3,47,51]
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-220000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
finally:
 for c in cs.values():c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
