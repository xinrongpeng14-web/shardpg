"""Read-only activation receipts, fences and node provenance after the failed switch."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/switch-business-migration-r125'
r={'scope':__doc__,'at':time.time(),'nodes':{}}
queries={
 'relations':"SELECT c.oid,c.relfilenode,c.relname,i.global_shard_id,coalesce((SELECT jsonb_agg(jsonb_build_array(conname,pg_get_expr(conbin,c.oid))) FROM pg_constraint WHERE conrelid=c.oid),'[]'::jsonb) FROM pg_class c LEFT JOIN partdist.shard_identity i ON i.local_oid=c.oid WHERE c.relname IN ('r29_witness_probe','r29_witness_probe_102013')",
 'receipts':"SELECT to_jsonb(t) FROM partdist.table_activation_local t",
 'authorizations':"SELECT to_jsonb(t) FROM partdist.table_activation_authorization t",
 'identity':"SELECT partdist.pg_raft_node_identity_status(),partdist.pg_raft_registered_node_identity(51)",
 'learners':"SELECT to_jsonb(t) FROM partdist.learner_storage_prepare t WHERE group_id=102013",
 'activity':"SELECT pid,application_name,state,wait_event,left(query,160) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND state='active' AND query NOT LIKE 'START_REPLICATION%'",
}
for n,port in ((1,18732),(3,18734),(51,18751)):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=15000 -c lock_timeout=1000 -c citus.override_table_visibility=off',application_name='r125-activation-observation');c.autocommit=True
 r['nodes'][n]={}
 try:
  for k,s in queries.items():
   with c.cursor() as q:
    try:q.execute(s);r['nodes'][n][k]=q.fetchall()
    except psycopg2.Error as e:r['nodes'][n][k]={'code':e.pgcode,'message':e.diag.message_primary}
 finally:c.close()
p=out/f'activation-observation-{int(r["at"])}.json';p.write_text(json.dumps(r,indent=2,default=str))
print(json.dumps({'evidence':str(p),'target':r['nodes'][51]},default=str))
