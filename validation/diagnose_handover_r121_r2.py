"""Read-only physical comparison diagnostics in the marked disposable fixture.
No warning, metadata, member or business row is changed.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/reconcile-handover-r121/result.json').read_text()).get('error')
out=root/'evidence/diagnose-handover-r121-r2';out.mkdir(exist_ok=False)
r={'scope':__doc__,'observations':{},'errors':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
for node,port,oid in ((3,18734,26233),(51,18751,18496)):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=240000 -c lock_timeout=5000',application_name='r121-handover-diagnostic');c.autocommit=True
 r['observations'][node]={}
 try:
  for key,query in [('fingerprint',f'SELECT partdist.shard_physical_fingerprint({oid})'),('schema',f'SELECT partdist.replica_schema_signature({oid})'),('membership','SELECT partdist.pg_raft_membership_status(102013)'),('recovery','SELECT partdist.pg_raft_group_local_recovery_status(102013)')]:
   try:
    with c.cursor() as q:q.execute(query);r['observations'][node][key]=q.fetchone()[0]
   except psycopg2.Error as e:r['errors'].append({'node':node,'key':key,'code':e.pgcode,'message':e.diag.message_primary})
   save()
 finally:c.close()
for key in ('fingerprint','schema','recovery'):
 a=r['observations'][3].get(key,{});b=r['observations'][51].get(key,{})
 r[key+'_differences']={k:[a.get(k),b.get(k)] for k in set(a)|set(b) if a.get(k)!=b.get(k)}
save();print(json.dumps({k:v for k,v in r.items() if k!='observations'},ensure_ascii=False))
