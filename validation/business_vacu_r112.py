"""Real two-shard VACU commit, update rollback and large external values after product activation. Not a migration/retirement acceptance test."""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior_transfer=json.loads((root/'evidence/business-vacu-r111/result.json').read_text())
assert prior_transfer.get('error') and not any(c['sql'].startswith('INSERT') for c in prior_transfer['calls'])
previous=json.loads((root/'evidence/business-vacu-r110/result.json').read_text())
assert previous.get('error') and not previous.get('committed'), 'reconcile previous business outcome before retrying'
resolved=json.loads((root/'evidence/business-vacu-r110/outcome-verified-observation.json').read_text())
for node in ('3','49'):
 assert resolved[node]['parwal-decision']==[[2,61441,102012,0,2,[102012,102013]]]
 assert resolved[node]['102012-bound'][0][0]>=281 and resolved[node]['pending']==[[False,0]]
assert resolved['3']['102012-rows']==[] and resolved['49']['102013-rows']==[]
assert json.loads((root/'evidence/activation-resume-r103/result.json').read_text())['passed']
assert json.loads((root/'evidence/schema-guards-r104/result.json').read_text())['passed']
assert json.loads((root/'evidence/upgrade-schema-guards-r112/result.json').read_text())['passed']
out=root/'evidence/business-vacu-r112';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]};ports={1:18732,2:18733,3:18734,49:18749,51:18751}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def conn(n):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=300000 -c lock_timeout=2000',application_name='r112-real-vacu');c.autocommit=True;return c
def execute(c,n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save();print(n,s,flush=True)
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:x['seconds']=time.time()-x['at'];save()
def sql(n,s,args=()):
 c=conn(n)
 try:return execute(c,n,s,args)
 finally:c.close()
def readiness(n,s,args=()):
 deadline=time.monotonic()+300
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in ('55000','55P03','57014'):raise
   assert time.monotonic()<deadline,'readiness did not converge: '+str(e)
   time.sleep(3)
c=None
try:
 r['vacu_before']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports};assert all(x==('on',0) for x in r['vacu_before'].values())
 r['primary_before']={g:sql(1,'SELECT primary_node FROM partdist.partition_map WHERE partition_id=%s::oid',(g,))[0][0] for g in (102012,102013)}
 if len(set(r['primary_before'].values()))==1:
  source=r['primary_before'][102012];target=3 if source==49 else 49
  r['before_transfer_proof']=readiness(source,'SELECT partdist.pg_raft_group_verify_replicas(102012)')[0][0]
  r['transfer']=sql(source,'SELECT partdist.pg_raft_group_transfer_leader(102012,%s,90000)',(target,))[0][0]
  deadline=time.monotonic()+300
  while True:
   current=sql(target,'SELECT partdist.pg_raft_membership_status(102012)')[0][0]
   routed=sql(1,'SELECT primary_node FROM partdist.partition_map WHERE partition_id=102012')[0][0]
   if current['role']=='leader' and current['last_applied']==current['journal_commit_index']==current['last_log_index'] and routed==target:break
   assert time.monotonic()<deadline,'planned primary transfer did not converge';time.sleep(3)
  r['after_transfer_proof']=readiness(target,'SELECT partdist.pg_raft_group_verify_replicas(102012)')[0][0]
  r['after_transfer_route']=readiness(1,'SELECT * FROM shardpg.sync_replica_route(102012)')
 r['primary_at_write']={g:sql(1,'SELECT primary_node FROM partdist.partition_map WHERE partition_id=%s::oid',(g,))[0][0] for g in (102012,102013)}
 assert len(set(r['primary_at_write'].values()))==2,'business acceptance requires two distinct worker participants'
 r['pre_write_proofs']={}
 for g,n in r['primary_at_write'].items():
  r['pre_write_proofs'][g]=readiness(n,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
  readiness(1,'SELECT * FROM shardpg.sync_replica_route(%s)',(g,))
 pairs=sql(1,"SELECT i,get_shard_id_for_distribution_column('public.r29_witness_probe'::regclass,i::bigint) FROM generate_series(1120001,1120040) i")
 chosen={g:next(i for i,s in pairs if s==g) for g in (102012,102013)};r['chosen']=chosen
 payload={g:''.join(hashlib.sha256(f'r101:{g}:{x}'.encode()).hexdigest() for x in range(512)) for g in chosen}
 r['payload_checksums']={g:hashlib.md5(p.encode()).hexdigest() for g,p in payload.items()}
 c=conn(1);execute(c,1,'BEGIN')
 # Absence checks belong to the same real distributed transaction as the
 # inserts; both participant branches still use the VACU handoff protocol.
 for g,i in chosen.items():assert execute(c,1,'SELECT count(*) FROM public.r29_witness_probe WHERE id=%s',(i,))[0][0]==0
 for g,i in chosen.items():execute(c,1,'INSERT INTO public.r29_witness_probe(id,payload) VALUES(%s,%s)',(i,payload[g]))
 execute(c,1,'COMMIT');r['committed']=True;save()
 expected=sorted((chosen[g],32768,r['payload_checksums'][g]) for g in chosen)
 check='SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id'
 r['after_commit']=execute(c,1,check,(list(chosen.values()),));assert r['after_commit']==expected
 execute(c,1,'BEGIN')
 for i in chosen.values():execute(c,1,"UPDATE public.r29_witness_probe SET payload='rolled-back-r101' WHERE id=%s",(i,))
 execute(c,1,'ROLLBACK')
 r['after_rollback']=execute(c,1,check,(list(chosen.values()),));assert r['after_rollback']==expected
 c.close();c=None
 deadline=time.monotonic()+180
 while True:
  r['vacu_prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports}
  if all(x==('on',0) for x in r['vacu_prepared'].values()):break
  assert time.monotonic()<deadline,'VACU transaction cleanup incomplete';time.sleep(2)
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 if c:c.close()
 for n in ports:
  f=root/f'node{n}/server.log'
  with f.open('rb') as h:h.seek(max(0,f.stat().st_size-200000));(out/f'failure-node{n}.log').write_bytes(h.read())
 raise
