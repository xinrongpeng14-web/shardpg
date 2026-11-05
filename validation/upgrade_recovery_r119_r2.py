"""Finish only r119's business-read recovery assertions, without reinstall/restart.
The first fixture treated a Raft leader as immediately ready for business reads;
the existing replica-shell fence correctly refused it before physical promotion.
Keep that first failure and wait for ordinary promotion, never bypass the fence.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/upgrade-recovery-r119/result.json').read_text())
assert prior['committed_prefix_preserved'] and prior['error'].startswith('FeatureNotSupported(')
assert all(v==['on','180000',0,0] for v in prior['vacu'].values())
assert all(prior['memberships'][f'{n}:102013']['config_index']==923 and prior['memberships'][f'{n}:102013']['configuration_snapshot_index']==923 for n in (3,49,51))
business=json.loads((root/'evidence/business-vacu-r116/result.json').read_text())
out=root/'evidence/upgrade-recovery-r119-r2';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'first_failure_preserved':'upgrade-recovery-r119/result.json'}
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
def save():(out/'result.json').write_text(json.dumps(r,default=str,indent=2))
def sql(n,s,args=()):
 item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=10,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r119-recovery-finish');c.autocommit=True
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall();return item['result']
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary};raise
 finally:
  if c:c.close()
  item['seconds']=time.time()-item['at'];save()
try:
 r['business']={};deadline=time.monotonic()+900
 for g in (102012,102013):
  while True:
   try:
    members={n:sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for n in ((3,49) if g==102012 else (3,49,51))}
    leaders=[n for n,m in members.items() if m['role']=='leader']
    if len(leaders)==1:
     leader=leaders[0];m=members[leader]
     rows=sql(leader,f'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_{g} WHERE id=%s',(business['chosen'][str(g)],))
     assert rows==[(business['chosen'][str(g)],256,business['payload_checksums'][str(g)])]
     r['business'][g]={'leader':leader,'rows':rows,'membership':m};save();break
   except psycopg2.Error as e:
    if e.pgcode not in ('0A000','55000','55P03','57014','08006'):raise
   assert time.monotonic()<deadline,'ordinary physical promotion did not finish; do not bypass the replica fence';time.sleep(5)
 r['vacu']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count()")[0] for n in ports}
 assert all(v==('on',0,0) for v in r['vacu'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in (1,3,49,51):
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
