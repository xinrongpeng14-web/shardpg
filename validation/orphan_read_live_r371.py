"""Exercise the installed C orphan reader using real self-connections and the
retained 114689 branch (data group102013, original coordinator102012).
r362 stopped before calling the C reader because its fixture incorrectly
queried the data group as coordinator; its empty result is preserved. A committed answer must match the original CTS; a
missing branch must remain unknown. This does not manufacture a CLOG slot.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r365/result.json').read_text())['passed']
assert json.loads((root/'evidence/install-branch-lookup-r370/result.json').read_text())['passed']
out=root/'evidence/orphan-read-live-r371';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]};connections=[]
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def query(c,n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'context':e.diag.context};raise
 finally:x['seconds']=time.time()-x['at'];save()
try:
 for n,port,oid in ((3,18734,26233),(47,18747,27054),(51,18751,18496)):
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=60000 -c lock_timeout=2000',application_name='r371-orphan-proof');c.autocommit=True;connections.append(c)
  profile=query(c,n,"SELECT current_setting('unix_socket_directories'),current_setting('shardpg.first_shard_coordinator'),(SELECT setting FROM pg_settings WHERE name='shardpg.prepare_timeout_ms')")[0]
  assert profile[1:]==('on','120000')
  if n==3:assert profile[0]==str(root/'socket')
  query(c,n,"BEGIN; SET LOCAL citus.enable_ddl_propagation=off; CREATE FUNCTION public.r371_orphan_read(oid,bigint,bigint) RETURNS jsonb AS '$libdir/pg_partdist','pg_partdist_test_orphan_read' LANGUAGE c STRICT VOLATILE; REVOKE ALL ON FUNCTION public.r371_orphan_read(oid,bigint,bigint) FROM PUBLIC; COMMIT;")
  assert query(c,n,'SELECT * FROM partdist.dtx_peek(102012,114689)')==[(1,3400009)]
  value=query(c,n,'SELECT public.r371_orphan_read(%s::oid,65536,3400008)',(oid,))[0][0]
  assert value=={'verdict':1,'commit_ts':3400009},('exact branch proof did not return original decision',n,value)
  missing=query(c,n,'SELECT public.r371_orphan_read(%s::oid,65536,3400007)',(oid,))[0][0]
  assert missing=={'verdict':4,'commit_ts':0},('wrong branch was accepted',n,missing)
  assert query(c,n,'SELECT public.r371_orphan_read(%s::oid,65536,0)',(oid,))[0][0]=={'verdict':4,'commit_ts':0}
 r['passed']=True
except BaseException as e:
 r['error']=repr(e)
 for n in (3,47,51):
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-200000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
finally:
 save()
 for c in connections:c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
