"""Read-only diagnosis of the legacy reprovision health predicate after r147.
No configuration, business data, membership or process changes.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/business-vacu-r147/result.json').read_text()).get('error')
out=root/'evidence/observe-replay-r150';out.mkdir(exist_ok=False)
r={'scope':__doc__,'nodes':{}}
for n,port in ((3,18734),(51,18751)):
    d=r['nodes'][n]={};c=None
    try:
        c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',
            passfile=str(root/'pgpass'),connect_timeout=20,
            options='-c statement_timeout=90000 -c lock_timeout=2000',
            application_name='r150-replay-observation');c.autocommit=True
        queries={
            'replay':"SELECT to_jsonb(s),partdist.shard_baseline_pending(shard),partdist.shard_local_copy_broken(shard),partdist.shard_divergence(shard) FROM partdist.replay_status() s",
            'physical':"SELECT global_shard_id,local_oid FROM partdist.shard_identity ORDER BY global_shard_id",
            'routes':"SELECT partition_id,primary_node,primary_term,secondary_nodes FROM partdist.partition_map WHERE partition_id IN(102012,102013)",
            'activity':"SELECT pid,application_name,backend_type,state,wait_event_type,wait_event,extract(epoch from clock_timestamp()-query_start),pg_blocking_pids(pid),left(query,180) FROM pg_stat_activity WHERE datname=current_database() AND state<>'idle' AND pid<>pg_backend_pid() ORDER BY pid"
        }
        for label,s in queries.items():
            x=d[label]={'sql':s,'at':time.time()}
            try:
                with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
            except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
            finally:x['seconds']=time.time()-x['at'];(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
    finally:
        if c:c.close()
print(json.dumps(r,default=str))
