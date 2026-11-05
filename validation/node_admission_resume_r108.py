"""Install and exercise the actual add_node orchestration on the sole disposable cluster.
Node51 has a previously admitted nonvoting identity; this tests resumption through
real learner/JOINT/FINAL and Citus metadata, not preparation of a new PGDATA.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/node-admission-live-r107/result.json').read_text()).get('error')
assert json.loads((root/'evidence/upgrade-schema-guards-r108/result.json').read_text()).get('passed')
out=root/'evidence/node-admission-live-r108';out.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=()):
 x={'node':n,'sql':s if len(s)<2000 else '<install node_admission.sql>','args':args,'at':time.time()};r['calls'].append(x);save()
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),options='-c statement_timeout=600000 -c lock_timeout=3000',application_name='r108-product-node-admission');c.autocommit=True
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:c.close();x['seconds']=time.time()-x['at'];save()
try:
 r['prepared_before']={n:sql(n,'SELECT gid FROM pg_prepared_xacts') for n in ports};assert not any(r['prepared_before'].values())
 script=pathlib.Path('/source/pg-partdist-src/sql/node_admission.sql').read_text()
 for n in ports:sql(n,'BEGIN; SET LOCAL citus.enable_ddl_propagation=off; '+script+'\nCOMMIT;')
 r['before']={n:sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in (1,2,3,49,51,57)}
 assert all(v['committed_voters']==[1,2,3,49,51] and v['phase']=='stable' for v in r['before'].values()), 'resume the actual FINAL from r107; never reenroll'
 r['peers_before']={n:sql(n,'SHOW pg_raft.peers')[0][0] for n in ports}
 command="SELECT * FROM shardpg.add_node('127.0.0.1',18751)"
 r['first']=sql(1,command);assert r['first'][-1][0]=='complete'
 r['repeat']=sql(1,command);assert r['repeat'][-1][0]=='complete'
 r['after']={n:sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in (1,2,3,49,51,57)}
 assert all(v['committed_voters']==[1,2,3,49,51] and v['phase']=='stable' for v in r['after'].values())
 assert r['after'][51]['local_voter']
 r['peers_after']={n:sql(n,'SHOW pg_raft.peers')[0][0] for n in ports};assert r['peers_after']==r['peers_before']
 r['metadata']={n:sql(n,'SELECT partdist.node_metadata_observation()')[0][0] for n in (1,2,3,49,51)}
 assert all(v['nodes']==r['metadata'][1]['nodes'] and v['shards']==r['metadata'][1]['shards'] and v['vacu']=='on' and v['prepared']==0 for v in r['metadata'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-180000:])
 raise
