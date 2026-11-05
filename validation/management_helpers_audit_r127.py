"""Read actual helper definitions and extension ownership; no catalog edits."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/management-helpers-audit-r127';out.mkdir(exist_ok=False)
r={'scope':__doc__,'nodes':{}}
for n,p in ((1,18732),(51,18751),(57,18757)):
 c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=15000',application_name='r127-management-helpers-audit');c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute("SELECT p.oid::regprocedure::text,pg_get_functiondef(p.oid),e.extname FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace LEFT JOIN pg_depend d ON d.classid='pg_proc'::regclass AND d.objid=p.oid AND d.deptype='e' LEFT JOIN pg_extension e ON e.oid=d.refobjid WHERE n.nspname='partdist' AND p.proname IN ('addr_exec','node_exec','colocated_bucket','group_leader_now') ORDER BY p.proname")
   r['nodes'][n]=q.fetchall()
 finally:c.close()
(out/'result.json').write_text(json.dumps(r,indent=2));print(json.dumps(r,indent=2))
