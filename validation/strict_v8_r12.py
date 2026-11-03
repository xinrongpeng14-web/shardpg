#!/usr/bin/env python3
"""Known disposable fixture certificate upgrade, not a production migration tool."""
import hashlib,json,os,pathlib,socket,subprocess,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
pg='/work/pg-install/bin'
source='/work/pg-raft-src-r12-local'
ports={1:18732,2:18733,3:18734,47:18747,49:18749}
evidence=root/'evidence'/'strict-v8-r12'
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
    args=[pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w']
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
    for n in ports: ctl(n,'stop')
    report['offline_hashes']={n:hashes(n) for n in ports};save()
    run(['make','-C',source,'install','PG_CONFIG='+pg+'/pg_config'],'install-r12')
    prior=json.loads((root/'evidence'/'strict-v8-r11'/'result.json').read_text())
    bundle=root/'evidence'/'strict-v8-r11'/'certificate'
    incarnations={int(n):v for n,v in prior['incarnations'].items()}
    report['incarnations']=incarnations
    assert prior['identities_before']['1'][1]==cluster
    for n in ports:
        assert prior['identities_before'][str(n)][3]==before[n][3]
        run([pg+'/pg_raft_node_genesis','install',str(root/f'node{n}'),str(bundle),str(n),before[n][3],incarnations[n]],f'local-identity-install-{n}',True)
    report['cert_sha256']=hashlib.sha256((bundle/'pg_raft_node_genesis').read_bytes()).hexdigest();save()
    for n in ports:
        ctl(n,'start')
        os.environ['PGPASSFILE']=str(root/('node47.pgpass' if n==47 else 'pgpass'))
        run([pg+'/psql','-X','-v','ON_ERROR_STOP=1','-h','127.0.0.1','-p',str(ports[n]),'-U','postgres','-d','postgres','-f',source+'/sql/node_identity_status.sql'],f'peer-sql-{n}')
    report['persisted_identities']={n:sql(n,'SELECT partdist.pg_raft_node_identity_status()')[0][0] for n in ports}
    for n,v in report['persisted_identities'].items():
        assert v['incarnation']==incarnations[n] and v['system_identifier']==before[n][3]
        assert v['state']==('active' if n in (1,2,3) else 'not_admitted')
    deadline=time.monotonic()+45
    while True:
        states={n:sql(n,'SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')[0] for n in ports}
        if sum(states[n][0]=='leader' for n in (1,2,3))==1 and all(states[n][0] in ('leader','follower') for n in (1,2,3)):break
        if time.monotonic()>deadline:raise RuntimeError('no stable strict identity quorum: '+repr(states))
        time.sleep(.5)
    report['states_after']=states
    assert all(states[n][0]!='leader' for n in (47,49))
    leader=next(n for n in (1,2,3) if states[n][0]=='leader')
    index=sql(leader,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
    report['proposal_index']=index;assert index>0
    deadline=time.monotonic()+30
    while True:
        progress={n:sql(n,'SELECT commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0')[0] for n in (1,2,3)}
        if all(v[0]>=index and v[1]>=index for v in progress.values()):break
        if time.monotonic()>deadline:raise RuntimeError('proposal not converged: '+repr(progress))
        time.sleep(.3)
    report['progress']=progress;report['passed']=True;save()
    print(json.dumps({'evidence':str(evidence),'leader':leader,'index':index,'progress':progress}))
except BaseException as e:
    report['error']=repr(e);save();raise
