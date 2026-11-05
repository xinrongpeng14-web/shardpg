"""Read committed physical decisions for the unknown r116 outcome; never replay business writes."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-schema-guards-r115-r2/result.json').read_text())['passed']
old=json.loads((root/'evidence/business-vacu-r116/result.json').read_text())
assert old.get('error') and not old.get('committed')
out=root/'evidence/outcome-r116-before-r117';out.mkdir(exist_ok=False)
result={'scope':__doc__,'dtxid':77827,'observations':[]}
ports={1:18732,3:18734,49:18749};connections={}
def query(n,s,args=()):
 c=connections.get(n)
 if c is None or c.closed:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r116-outcome-observer');c.autocommit=True;connections[n]=c
 with c.cursor() as q:
  q.execute(s,args) if args else q.execute(s)
  return q.fetchall() if q.description else None
def save():(out/'result.json').write_text(json.dumps(result,indent=2,default=str))
try:
 deadline=time.monotonic()+300
 while True:
  obs={'at':time.time(),'nodes':{}};result['observations'].append(obs);save()
  for n in ports:
   d={};obs['nodes'][n]=d
   d['prepared']=query(n,'SELECT gid FROM pg_prepared_xacts ORDER BY gid')
   d['pending']=query(n,'SELECT partdist.dtx_pending_exists(77827),partdist.dtx_pending_count()')
   d['decision']=query(n,'SELECT to_jsonb(d) FROM partdist.dtx_decision d WHERE dtxid=77827')
   d['chosen_commit']=query(n,'SELECT to_jsonb(d) FROM partdist.dtx_commit_decided d WHERE dtxid=77827')
   if n==1:continue
   d['groups']={}
   for gid in (102012,102013):
    s=query(n,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0]
    oid=query(n,'SELECT local_oid FROM partdist.shard_identity WHERE global_shard_id=%s',(gid,))[0][0]
    bound=query(n,'SELECT partdist.pg_raft_group_committed_plsn(%s)',(gid,))[0][0]
    records=query(n,'SELECT g,d.* FROM generate_series(1,%s) g CROSS JOIN LATERAL partdist.partwal_read_dtx_record(%s::oid,g) d WHERE d.dtxid=77827 ORDER BY g',(bound,oid))
    g={'membership':s,'oid':oid,'committed_plsn':bound,'records':records};d['groups'][gid]=g
    if s['role']=='leader':
     # The direct physical table is read only on its current legitimate primary.
     g['business_rows']=query(n,f'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_{gid} WHERE id=ANY(%s::bigint[]) ORDER BY id',(list(old['chosen'].values()),))
   save()
  # A native prepared count or transactional SQL projection alone is not proof.
  verdicts=[]
  for n in (3,49):
   for row in obs['nodes'][n]['groups'][102012]['records']:
    if row[1]==2 and row[2]==77827 and row[3]==102012 and row[4]>0 and row[5]==1 and row[6]==[102012,102013]:verdicts.append((n,row[4]))
  finished=all(not d['prepared'] and d['pending']==[(False,0)] for d in obs['nodes'].values())
  rows_present=all(g.get('business_rows')==[(old['chosen'][str(gid)],256,old['payload_checksums'][str(gid)])] for n in (3,49) for gid,g in obs['nodes'][n]['groups'].items() if g['membership']['role']=='leader')
  if {v[0] for v in verdicts}=={3,49} and len({v[1] for v in verdicts})==1 and finished and rows_present:
   result.update(passed=True,outcome='durable_commit',observation=obs);save();break
  assert time.monotonic()<deadline,'unknown business outcome not resolved; preserve original request and replicas'
  time.sleep(5)
except BaseException as e:result['error']=repr(e);save();raise
finally:
 for c in connections.values():c.close()
print(json.dumps({'passed':result.get('passed',False),'evidence':str(out)}))
