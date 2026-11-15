"""Verify actual VACU business after previously completed migration/removal.
Only the dedicated disposable fixture; never repeat an uncertain COMMIT.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/finish-migrations-resume-r395/result.json').read_text())
completed=json.loads((root/'evidence/finish-remove-only-r405/result.json').read_text())
assert prior.get('error')=='KeyboardInterrupt()' and 'post_move_business' not in prior
assert completed.get('passed') and completed['completed']['state']=='complete'
first=json.loads((root/'evidence/post-remove-business-r407/result.json').read_text())
assert first.get('error') and not first.get('post_move_business',{}).get('commit_started')
assert 'replica route requires the stable committed data leader configuration' in first['error']
second=json.loads((root/'evidence/post-remove-business-resume-r411/result.json').read_text())
assert second.get('error') and not second.get('post_move_business',{}).get('commit_started')
assert all(prior['groups'][str(g)]['cleanup']['stage']=='complete' for g in (102012,102013))
out=root/'evidence/post-remove-business-resume-r412';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'before_business':{int(g):[tuple(row) for row in rows] for g,rows in prior['before_business'].items()},'retained_data_history':prior['retained_data_history'],'seal':completed['source_seal'],'prior_migration':str(root/'evidence/finish-migrations-resume-r395/result.json'),'prior_removal':str(root/'evidence/finish-remove-only-r405/result.json')}
ports={1:18732,2:18733,3:18734,47:18747,51:18751}
conns={}

def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')


def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  c=conns.get(n)
  if c is None or c.closed:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=30,options='-c statement_timeout=300000 -c lock_timeout=2000 -c citus.override_table_visibility=false',application_name='r154-migration-closure');c.autocommit=True;conns[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint,'context':e.diag.context}
  c=conns.pop(n,None)
  if c:c.close()
  raise
 finally:x['seconds']=time.time()-x['at'];save()


def ready(n,s,args=(),budget=1200):
 end=time.monotonic()+budget
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in (None,'55000','55P03','57014','08006') or time.monotonic()>end:raise
   time.sleep(5)


def business_rows(g):
 leader=ready(1,'SELECT partdist.group_leader_now(%s,ARRAY[3,47,51])',(g,))[0][0]
 assert leader in (3,47,51)
 return ready(leader,f'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_{g} ORDER BY id')


def history():
 return {p.name:hashlib.sha256(p.read_bytes()).hexdigest() for g in (102012,102013) for p in (root/'node51').glob('pg_raft*'+str(g)) if p.is_file()}


def post_move_business():
 # Exercise actual writes through the new placement after source cleanup and
 # node retirement. Observing historical rows alone would miss a broken VACU
 # handoff, unreleased target fence or Citus placement on the new worker.
 x=r['post_move_business']={'scope':'new real VACU transaction after complete removal; no lost COMMIT is retried'};save()
 leaders={g:ready(1,'SELECT partdist.group_leader_now(%s,ARRAY[3,47])',(g,))[0][0] for g in (102012,102013)}
 assert set(leaders.values())<=set((3,47))
 if len(set(leaders.values()))==1:
  source=leaders[102012];target=47 if source==3 else 3
  ready(source,'SELECT partdist.pg_raft_group_verify_replicas(102012)')
  x['transfer']=ready(source,'SELECT partdist.pg_raft_group_transfer_leader(102012,%s,90000)',(target,))[0][0];save()
 for g in leaders:
  ready(1,'SELECT * FROM shardpg.sync_replica_route(%s)',(g,))
 leaders={g:ready(1,'SELECT partdist.group_leader_now(%s,ARRAY[3,47])',(g,))[0][0] for g in leaders}
 assert set(leaders.values())=={3,47};x['leaders']=leaders;save()
 x['proofs']={}
 for g,n in leaders.items():
  proof=ready(n,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
  assert proof['committed_voters']==[3,47] and proof['state']=='voting_replicas_verified'
  assert ready(1,'SELECT primary_node FROM partdist.partition_map WHERE partition_id=%s::oid',(g,))==[(n,)]
  x['proofs'][g]=proof;save()
 for n in (1,2,3,47):
  assert sql(n,"SELECT current_setting('shardpg.first_shard_coordinator')")==[('on',)]
 pairs=sql(1,"SELECT i,get_shard_id_for_distribution_column('public.r29_witness_probe'::regclass,i::bigint) FROM generate_series(1710001,1710040) i")
 chosen={g:next(i for i,s in pairs if s==g) for g in leaders}
 payload={g:''.join(hashlib.sha256(f'r171-postmove:{g}:{i}'.encode()).hexdigest() for i in range(4)) for g in leaders}
 expected=sorted((chosen[g],256,hashlib.md5(payload[g].encode()).hexdigest()) for g in leaders)
 x['chosen']=chosen;x['expected']=expected;save()
 check='SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id'
 sql(1,'BEGIN')
 for g,i in chosen.items():
  assert sql(1,'SELECT count(*) FROM public.r29_witness_probe WHERE id=%s',(i,))==[(0,)]
  sql(1,'INSERT INTO public.r29_witness_probe(id,payload) VALUES(%s,%s)',(i,payload[g]))
 x['commit_started']=True;save()
 sql(1,'COMMIT');x['commit_returned']=True;save()
 def read_back():
  # VACU reads also create distributed transaction state. Preserve the first
  # failure and its transaction identity before starting another request;
  # retries here must not hide an unresolved control reply behind new reads.
  rows=sql(1,check,(list(chosen.values()),))
  assert rows==expected;return rows
 x['after_commit']=read_back();save()
 sql(1,'BEGIN')
 for i in chosen.values():sql(1,"UPDATE public.r29_witness_probe SET payload='post-move-rollback' WHERE id=%s",(i,))
 sql(1,'ROLLBACK');x['rollback_returned']=True;save()
 x['after_rollback']=read_back();save()
 # Recheck all old rows, not just the two new inserts, in both migrated groups.
 for g in leaders:
  expected_group=sorted([tuple(row) for row in r['before_business'][g]]+[row for row in expected if row[0]==chosen[g]])
  assert business_rows(g)==expected_group
 end=time.monotonic()+600
 while True:
  x['cleanup']={n:sql(n,'SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)')[0] for n in (1,2,3,47,51)};save()
  if all(v==(0,0,0) for v in x['cleanup'].values()):break
  assert time.monotonic()<end,'post-migration VACU transaction cleanup remains pending';time.sleep(5)
 assert history()==r['retained_data_history']
 assert sql(51,'SELECT partdist.pg_raft_node_retirement_status()')[0][0]==r['seal']
 x['passed']=True;save()


try:
 save()
 r['initial']={}
 for n in ports:
  x=sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx)")[0]
  assert x==('on',0,0,0),(n,x)
  r['initial'][n]=x;save()
 for n in (1,2,3,47):
  m=ready(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
  assert m['phase']=='stable' and m['committed_voters']==[1,2,3,47] and m['learners']==[]
  assert sql(n,'SELECT partdist.pg_raft_registered_node_identity(51)')[0][0]['state']=='retired'
 assert sql(51,'SELECT partdist.pg_raft_node_retirement_status()')[0][0]==r['seal']
 assert history()==r['retained_data_history']
 r['preconditions_verified']=True;save()
 # The previous attempt transferred leadership but ended before any write.
 # Wait for the normal promotion worker to publish its validated route. Never
 # manufacture an acknowledgement or re-issue that completed transfer.
 deadline=time.monotonic()+1200
 while True:
  memberships={n:ready(n,'SELECT partdist.pg_raft_membership_status(102012)')[0][0] for n in (3,47)}
  routes={n:ready(n,'SELECT primary_node,primary_term FROM partdist.partition_map WHERE partition_id=102012::oid')[0] for n in (1,3,47)}
  leaders=[n for n,m in memberships.items() if m['role']=='leader']
  if len(leaders)==1:
   leader=leaders[0];term=memberships[leader]['current_term']
   if all(v==(leader,term) for v in routes.values()) and all(m['phase']=='stable' and m['committed_voters']==[3,47] for m in memberships.values()):
    r['normal_route_converged']={'memberships':memberships,'routes':routes};save();break
  assert time.monotonic()<deadline,'normal leader promotion/route update has not converged'
  time.sleep(10)
 for g in (102012,102013):assert business_rows(g)==r['before_business'][g]
 post_move_business()
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save();raise
finally:
 for c in conns.values():c.close()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
