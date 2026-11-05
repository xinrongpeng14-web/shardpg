"""Read-only wait and lock observation of the existing disposable fixture.
No process signal, configuration change, business write or protocol bypass.
"""
import json
import pathlib
import socket
import time
import psycopg2

root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/observe-business-r147'
out.mkdir(exist_ok=False)
r={'scope':__doc__,'nodes':{}}
for n,port in ((1,18732),(3,18734),(51,18751)):
    item=r['nodes'][n]={}
    c=None
    try:
        c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',
            passfile=str(root/'pgpass'),connect_timeout=20,
            options='-c statement_timeout=20000 -c lock_timeout=1000',
            application_name='r147-wait-observation')
        c.autocommit=True
        with c.cursor() as q:
            # Bound query text; none of these application statements carries
            # connection credentials. Still retain no raw libpq errors.
            q.execute("SELECT pid,application_name,backend_type,state,wait_event_type,wait_event,"
                      "extract(epoch from clock_timestamp()-query_start),pg_blocking_pids(pid),left(query,180) "
                      "FROM pg_stat_activity WHERE datname=current_database() AND state<>'idle' AND pid<>pg_backend_pid() ORDER BY pid")
            item['activity']=q.fetchall()
            q.execute("SELECT locktype,pid,classid,objid,objsubid,mode,granted FROM pg_locks WHERE locktype='advisory' ORDER BY pid,classid,objid")
            item['advisory_locks']=q.fetchall()
    except psycopg2.Error as e:
        item['error']={'code':e.pgcode,'message':e.diag.message_primary}
    finally:
        if c:c.close()
    (out/'result.json').write_text(json.dumps(r,indent=2,default=str))
print(json.dumps(r,default=str))
