#!/usr/bin/env python3
"""Actual control RDL reservation, idempotency, restart and unknown outcome."""
import json,os,pathlib,select,socket,subprocess,time,uuid
import psycopg2
from psycopg2.extensions import POLL_OK,POLL_READ,POLL_WRITE
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
os.environ['PGPASSFILE']=str(root/'pgpass')
evidence=root/'evidence'/'node-address-v8-r2';evidence.mkdir(exist_ok=False)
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
    l=leader();identity=sql(51,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
    args=tuple(json.loads((root/'evidence'/'node-address-v8-r1'/'result.json').read_text())['request'])
    assert args[:3]==(51,identity['system_identifier'],identity['incarnation'])
    report['resumes']='node-address-v8-r1; original durable request UUID retained'
    report['request']=args;report['before']={n:state(n) for n in (1,2,3,51)}
    report['configured_addresses_before']={n:sql(n,"SELECT current_setting('pg_raft.peers')")[0][0] for n in ports};save()
    result=sql(l,statement,args)[0][0];report['first']=result;save()
    assert result['state']=='control_committed' and result['voting_granted'] is False
    index=result['control_index'];report['caught']=caught(index)
    report['projection']={n:sql(n,'SELECT state,hostname,port,last_index FROM partdist.raft_node_identity_current WHERE node_id=51') for n in (1,2,3,51)}
    assert all(v==[('staging','127.0.0.1',18751,index)] for v in report['projection'].values())
    assert sql(51,'SELECT partdist.pg_raft_node_identity_status()')[0][0]['state']=='staging'
    assert state(51)[0]=='follower'
    tail=state(l)[5];assert sql(l,statement,args)[0][0]==result and state(l)[5]==tail
    report['retry']=result
    for label,bad in [('uuid_reused',(*args[:4],18752,args[5])),
                      ('endpoint_reassigned',(*args[:3],'127.0.0.1',18732,str(uuid.uuid4()))),
                      ('identity_changed',(51,str(int(args[1])+1),*args[2:5],str(uuid.uuid4())))]:
        try:sql(l,statement,bad);raise AssertionError(label+' accepted')
        except psycopg2.Error as e:report[label]={'sqlstate':e.pgcode,'message':e.diag.message_primary}
        assert state(l)[5]==tail
    ctl(51,'stop');ctl(51,'start');report['restart']=caught(index)
    assert sql(51,'SELECT partdist.pg_raft_node_identity_status()')[0][0]['incarnation']==identity['incarnation']
    # The caught-up STAGING replica must neither win nor supply the missing vote.
    l=leader();stopped=[]
    try:
        for n in (1,2,3):
            if n!=l:ctl(n,'stop');stopped.append(n)
        before=state(l);answer=sql(l,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
        after=state(l);target=state(51)
        report['learner_not_quorum']={'before':before,'reply':answer,'after':after,'target':target};save()
        assert answer==0 and after[3]==before[3] and after[5]==before[5]+1
        assert target[0]=='follower'
        assert target[5]>=after[5], 'test must prove learner actually ACKed the uncommitted tail'
    finally:
        for n in stopped:ctl(n,'start')
    l=leader();barrier=sql(l,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0];assert barrier>0
    report['recovered']=caught(barrier)
    assert sql(l,statement,args)[0][0]==result
    ctl(l,'stop')
    try:
        new=leader(tuple(n for n in (1,2,3) if n!=l))
        report['leader_after_exit']=new
        assert sql(new,statement,args)[0][0]==result
        barrier=sql(new,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0];assert barrier>0
        report['learner_after_leader_exit']=caught(barrier,tuple(n for n in (1,2,3,51) if n!=l))
    finally:ctl(l,'start')
    report['final']=caught(barrier)
    report['configured_addresses_after']={n:sql(n,"SELECT current_setting('pg_raft.peers')")[0][0] for n in ports}
    assert report['configured_addresses_before']==report['configured_addresses_after']
    report['metadata_counts']=sql(1,"SELECT (SELECT count(*) FROM partdist.node_map WHERE node_id=51),(SELECT count(*) FROM pg_dist_node WHERE nodeport=18751)")
    assert report['metadata_counts']==[(0,0)]
    assert sql(1,'SELECT partdist.pg_raft_group_membership_change_supported(0)')[0][0] is False
    report['passed']=True;save();print(json.dumps({'evidence':str(evidence),'index':index,'final':report['final']}))
except BaseException as e:
    report['error']=repr(e);save();raise
