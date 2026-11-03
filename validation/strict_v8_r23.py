#!/usr/bin/env python3
"""Known disposable fixture certificate upgrade, not a production migration tool."""
import hashlib,json,os,pathlib,socket,subprocess,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
pg='/work/pg-install/bin'
source='/work/pg-raft-src-r23-heartbeat'
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
evidence=root/'evidence'/'strict-v8-r23'
evidence.mkdir(exist_ok=False)
report={'scope':'known disposable fixture only; not an old-data upgrade proof','steps':[]}
def save(): (evidence/'result.json').write_text(json.dumps(report,indent=2,default=str))
def run(args,label,postgres=False):
    if postgres: args=['runuser','-u','postgres','--']+args
    p=subprocess.run(args,text=True,capture_output=True,timeout=120)
    (evidence/(label+'.log')).write_text(p.stdout+p.stderr)
    report['steps'].append({'step':label,'code':p.returncode});save()
    if p.returncode: raise RuntimeError(label)
    return p.stdout

def sql(n,query,args=()):
    os.environ['PGPASSFILE']=str(root/('node47.pgpass' if n==47 else 'pgpass'))
    c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',connect_timeout=5)
    c.autocommit=True
    try:
        with c.cursor() as q:
            q.execute(query,args);return q.fetchall()
    finally:c.close()
def ctl(n,action):
    args=['env','PGPASSFILE='+str(root/('node47.pgpass' if n==47 else 'pgpass')),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w']
    args+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start']
    run(args,f'{action}-{n}',True)
def hashes(n):
    data=root/f'node{n}'
    return {p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in data.iterdir()
            if p.is_file() and (p.name.startswith('pg_raft_') or p.name.startswith('.raft-group'))}
try:
    before={n:sql(n,"SELECT current_setting('pg_raft.node_id'),partdist.pg_raft_cluster_uuid(),partdist.pg_raft_bootstrap_voters(),system_identifier::text FROM pg_control_system()") [0] for n in ports}
    cluster=before[1][1]
    for n,v in before.items(): assert v[0]==str(n) and v[1]==cluster and v[2]=='1,2,3'
    report['identities_before']=before
    report['states_before']={n:sql(n,'SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0') for n in ports}
    for n in ports:
        if (root/f'node{n}'/'postmaster.pid').exists():ctl(n,'stop')
    report['offline_hashes']={n:hashes(n) for n in ports};save()
    run(['make','-C',source,'install','PG_CONFIG='+pg+'/pg_config'],'install-r23')
    run(['make','-C','/work/pg-partdist-r20-current','install','PG_CONFIG='+pg+'/pg_config'],'install-current-partdist')
    report['installed']='r23-heartbeat-and-r22-discovery + current partdist'
    for n in ports:
        ctl(n,'start')
        envpass=str(root/('node47.pgpass' if n==47 else 'pgpass'))
        run(['env','PGPASSFILE='+envpass,pg+'/psql','-X','-v','ON_ERROR_STOP=1','-h','127.0.0.1','-p',str(ports[n]),'-U','postgres','-d','postgres','-f',source+'/sql/service_connectivity.sql'],f'activate-sql-{n}')
    for n in ports:
        envpass=str(root/('node47.pgpass' if n==47 else 'pgpass'))
        for label,file in [('local-replica-recovery',source+'/sql/local_replica_recovery.sql'),
                           ('scale-operations','/work/pg-partdist-r20-current/sql/scale_operations.sql'),
                           ('onboarding-prepare','/work/pg-partdist-r20-current/sql/onboarding_prepare.sql')]:
            cmd=['env','PGPASSFILE='+envpass,'PGOPTIONS=-c citus.enable_ddl_propagation=off',pg+'/psql','-X','-v','ON_ERROR_STOP=1','-h','127.0.0.1','-p',str(ports[n]),'-U','postgres','-d','postgres']
            if label!='scale-operations':cmd+=['--single-transaction']
            run(cmd+['-f',file],f'{label}-{n}')
    report['vacu_gucs']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),current_setting('shardpg.prepare_timeout_ms',true)")[0] for n in ports}
    assert all(v[0]=='on' for v in report['vacu_gucs'].values())
    report['service_probes']={n:sql(n,'SELECT partdist.pg_raft_service_connectivity()')[0][0] for n in ports}
    assert all(v['ok'] is True and v['node_id']==n for n,v in report['service_probes'].items())
    report['persisted_identities']={n:sql(n,'SELECT partdist.pg_raft_node_identity_status()')[0][0] for n in ports}
    for n,v in report['persisted_identities'].items():
        assert v['system_identifier']==before[n][3]
        assert v['state']==('active' if n in (1,2,3) else ('active' if n in (49,51,57) else 'not_admitted'))
    report['configurations']={n:sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in (1,2,3,49,51,57)}
    for n,m in report['configurations'].items():
        assert m['source']=='durable_config_journal' and m['committed_voters']==[1,2,3]
        assert m['membership_change_supported'] is False and m['local_voter']==(n in (1,2,3))
    deadline=time.monotonic()+90
    while True:
        states={n:sql(n,'SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')[0] for n in ports}
        if sum(states[n][0]=='leader' for n in (1,2,3))==1 and all(states[n][0] in ('leader','follower') for n in (1,2,3)):break
        if time.monotonic()>deadline:raise RuntimeError('no stable strict identity quorum: '+repr(states))
        time.sleep(.5)
    report['states_after']=states
    assert all(states[n][0]!='leader' for n in (47,49,51))
    leader=next(n for n in (1,2,3) if states[n][0]=='leader')
    index=sql(leader,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
    report['proposal_index']=index;assert index>0
    deadline=time.monotonic()+90
    while True:
        progress={n:sql(n,'SELECT commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0')[0] for n in (1,2,3,49,51,57)}
        if all(v[0]>=index and v[1]>=index for v in progress.values()):break
        if time.monotonic()>deadline:raise RuntimeError('proposal not converged: '+repr(progress))
        time.sleep(.3)
    report['progress']=progress;report['passed']=True;save()
    print(json.dumps({'evidence':str(evidence),'leader':leader,'index':index,'progress':progress}))
except BaseException as e:
    report['error']=repr(e);save();raise
