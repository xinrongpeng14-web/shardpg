#!/usr/bin/env python3
"""Actual control RDL reservation, idempotency, restart and unknown outcome."""
import json,os,pathlib,select,socket,subprocess,time,uuid
import psycopg2
from psycopg2.extensions import POLL_OK,POLL_READ,POLL_WRITE
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
os.environ['PGPASSFILE']=str(root/'pgpass')
evidence=root/'evidence'/'node-address-v8-r3';evidence.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751}
report={'scope':'durable address and passive control-prefix catch-up only; no voting or data migration','steps':[]}
seq=0

def save(): (evidence/'result.json').write_text(json.dumps(report,indent=2,default=str))
def conn(n,**kwargs):
    return psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',connect_timeout=5,
                            passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),**kwargs)
def sql(n,q,args=()):
    c=conn(n);c.autocommit=True
    try:
        with c.cursor() as cur:
            cur.execute('SET statement_timeout=30000');cur.execute(q,args);return cur.fetchall()
    finally:c.close()
def state(n):return sql(n,'SELECT state,current_term,leader_node_id,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
def ctl(n,action):
    global seq
    seq+=1
    args=['runuser','-u','postgres','--',pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','45']
    args+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start']
    p=subprocess.run(args,text=True,capture_output=True,timeout=50)
    (evidence/f'{seq:02}-{action}-{n}.log').write_text(p.stdout+p.stderr)
    report['steps'].append({'step':f'{action}-{n}','code':p.returncode});save()
    assert p.returncode==0,(n,action,p.stdout,p.stderr)
def leader(nodes=(1,2,3)):
    deadline=time.monotonic()+30
    while True:
        states={n:state(n) for n in nodes};ls=[n for n,s in states.items() if s[0]=='leader']
        if len(ls)==1 and all(s[0] in ('leader','follower') for s in states.values()):return ls[0]
        if time.monotonic()>deadline:raise RuntimeError(repr(states))
        time.sleep(.3)
def projected(nodeid,index,nodes=(1,2,3)):
    deadline=time.monotonic()+30
    while True:
        rows={n:sql(n,'SELECT state,last_index FROM partdist.raft_node_identity_current WHERE node_id=%s',(nodeid,)) for n in nodes}
        if all(v==[('staging',index)] for v in rows.values()):return rows
        if time.monotonic()>deadline:raise RuntimeError('projection not converged: '+repr(rows))
        time.sleep(.3)
def params(nodeid,req):
    i=sql(nodeid,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
    return (nodeid,i['system_identifier'],i['incarnation'],req)
statement='SELECT partdist.pg_raft_register_node_address(%s,%s,%s::uuid,%s,%s,%s::uuid)'
def caught(index,nodes=(1,2,3,51)):
    deadline=time.monotonic()+180
    while True:
        states={n:state(n) for n in nodes};report['latest_states']=states;save()
        if all(s[3]>=index and s[4]>=index for s in states.values()):return states
        if time.monotonic()>deadline:raise RuntimeError('prefix did not converge: '+repr(states))
        time.sleep(.4)
try:
    prior=json.loads((root/'evidence'/'node-address-v8-r2'/'result.json').read_text())
    assert prior['learner_not_quorum']['reply']==0
    assert prior['learner_not_quorum']['target'][5]==prior['learner_not_quorum']['after'][5]
    args=tuple(prior['request']);result=prior['first'];index=result['control_index']
    report['resumes']='node-address-v8-r2; continue after leader changed during recovery proposal'
    report['request']=args;report['original_index']=index;report['prior_failure']=prior['error'];save()
    def repeat(nodes=(1,2,3)):
        deadline=time.monotonic()+60
        while True:
            current=leader(nodes);reply=sql(current,statement,args)[0][0]
            if reply==result:return current
            assert reply['state']=='outcome_unknown',reply
            if time.monotonic()>deadline:raise RuntimeError('same UUID retry did not resolve')
            time.sleep(.3)
    l=repeat();barrier=state(l)[3];report['recovered']=caught(barrier)
    ctl(l,'stop')
    try:
        new=repeat(tuple(n for n in (1,2,3) if n!=l));report['leader_after_exit']=new
        report['learner_after_leader_exit']=caught(state(new)[3],tuple(n for n in (1,2,3,51) if n!=l))
    finally:ctl(l,'start')
    l=repeat();barrier=state(l)[3];report['final']=caught(barrier)
    # A verified ACTIVE sender cannot obtain a vote from the STAGING node.
    local=sql(l,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
    passive=sql(51,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
    hello='SELECT partdist.pg_raft_peer_hello_v2(%s,%s,%s,%s,%s,%s,%s)'
    cert=(root/f'node{l}'/'pg_raft_node_genesis').read_bytes()
    c=conn(51);c.autocommit=True
    try:
        with c.cursor() as cur:
            cur.execute(hello,(psycopg2.Binary(uuid.UUID(local['cluster_uuid']).bytes),[1,2,3],l,51,
                        psycopg2.Binary(cert),local['system_identifier'],psycopg2.Binary(uuid.UUID(local['incarnation']).bytes)))
            assert cur.fetchone()[0] is not None
            before=state(51)
            cur.execute('SELECT partdist.pg_raft_rpc(%s)',(f'RV {before[1]+100} {l} {before[5]} {before[1]} 0',))
            reply=cur.fetchone()[0];after=state(51)
            report['passive_vote_refused']={'before':before,'reply':reply,'after':after}
            assert reply.split()[1]=='0' and after[1]==before[1]
    finally:c.close()
    c=conn(l);c.autocommit=True
    try:
        with c.cursor() as cur:
            cur.execute(hello,(psycopg2.Binary(uuid.UUID(local['cluster_uuid']).bytes),[1,2,3],51,l,
                        psycopg2.Binary(cert),passive['system_identifier'],psycopg2.Binary(uuid.UUID(passive['incarnation']).bytes)))
            assert cur.fetchone()[0] is None
            report['passive_sender_refused']=True
    finally:c.close()
    report['configured_addresses_after']={n:sql(n,"SELECT current_setting('pg_raft.peers')")[0][0] for n in ports}
    assert report['configured_addresses_after']==prior['configured_addresses_before']
    report['metadata_counts']=sql(1,"SELECT (SELECT count(*) FROM partdist.node_map WHERE node_id=51),(SELECT count(*) FROM pg_dist_node WHERE nodeport=18751)")
    assert report['metadata_counts']==[(0,0)]
    assert sql(1,'SELECT partdist.pg_raft_group_membership_change_supported(0)')[0][0] is False
    report['passed']=True;save();print(json.dumps({'evidence':str(evidence),'index':index,'final':report['final']}))
except BaseException as e:
    report['error']=repr(e);save();raise
