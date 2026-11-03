#!/usr/bin/env python3
"""Actual control RDL reservation, idempotency, restart and unknown outcome."""
import json,os,pathlib,select,socket,subprocess,time,uuid
import psycopg2
from psycopg2.extensions import POLL_OK,POLL_READ,POLL_WRITE
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
os.environ['PGPASSFILE']=str(root/'pgpass')
evidence=root/'evidence'/'node-activate-v8-r1';evidence.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751}
report={'scope':'nonvoting identity activation, fresh durable prefix proof, retries and restart; not membership or data migration','steps':[]}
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
statement='SELECT partdist.pg_raft_activate_node_identity(%s,%s,%s::uuid,%s::uuid)'
def caught(index,nodes=(1,2,3,51)):
    deadline=time.monotonic()+180
    while True:
        states={n:state(n) for n in nodes};report['latest_states']=states;save()
        if all(s[3]>=index and s[4]>=index for s in states.values()):return states
        if time.monotonic()>deadline:raise RuntimeError('prefix did not converge: '+repr(states))
        time.sleep(.4)
def reject(label,query,args,code='55000'):
    before=state(l)
    try:sql(l,query,args);raise AssertionError(label+' unexpectedly accepted')
    except psycopg2.Error as e:
        report[label]={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail}
        assert e.pgcode==code,(e.pgcode,str(e))
    after=state(l);assert before[5]==after[5];save()
def active(n,index):
    states=caught(index,(1,2,3,49,51))
    identities={x:sql(x,'SELECT partdist.pg_raft_node_identity_status()')[0][0] for x in (n,)}
    configs={x:sql(x,'SELECT partdist.pg_raft_membership_status(0)')[0][0] for x in (1,2,3,49,51)}
    assert identities[n]['state']=='active'
    assert all(c['committed_voters']==[1,2,3] and c['effective_old_voters']==[1,2,3] and not c['committed_new_voters'] for c in configs.values())
    assert configs[n]['local_voter'] is False
    return {'states':states,'identity':identities[n],'configs':configs}
try:
    l=leader();report['before']={n:state(n) for n in (1,2,3,49,51)}
    caught(state(l)[3],(1,2,3,49,51))
    p51=params(51,str(uuid.uuid4()));p49=params(49,str(uuid.uuid4()));p47=params(47,str(uuid.uuid4()))
    report['requests']={'51':p51,'49':p49,'47':p47};save()
    reject('missing_registered_address',statement,p47)
    reject('identity_mismatch',statement,(49,str(int(p49[1])+1),p49[2],str(uuid.uuid4())))
    ctl(51,'stop')
    try:reject('target_unreachable',statement,p51)
    finally:ctl(51,'start')
    caught(state(l)[3],(1,2,3,49,51))
    c=conn(l)
    try:
        with c.cursor() as q:
            q.execute('BEGIN')
            try:q.execute(statement,p51);raise AssertionError('explicit transaction accepted')
            except psycopg2.Error as e:
                assert e.pgcode=='25001';report['explicit_transaction_rejected']=e.pgcode
        c.rollback()
    finally:c.close()
    r=sql(l,statement,p51)[0][0];report['activation51']=r;save()
    assert r['state']=='control_committed',r
    index=r['control_index'];report['active51']=active(51,index);save()
    tail=state(l)[5];assert sql(l,statement,p51)[0][0]==r and state(l)[5]==tail
    reject('request_parameter_conflict',statement,(49,p49[1],p49[2],p51[3]),'22023')
    ctl(51,'stop');ctl(51,'start')
    report['restart51']=active(51,index);save()
    # ACTIVE is a peer identity, not a voter. Both sender and receiver fences.
    hello='SELECT partdist.pg_raft_peer_hello_v2(%s,%s,%s,%s,%s,%s,%s)'
    def session(sender,target):
        identity=sql(sender,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
        c=conn(target);c.autocommit=True
        with c.cursor() as q:
            q.execute(hello,(psycopg2.Binary(uuid.UUID(identity['cluster_uuid']).bytes),[1,2,3],sender,target,
                      psycopg2.Binary((root/f'node{sender}'/'pg_raft_node_genesis').read_bytes()),identity['system_identifier'],
                      psycopg2.Binary(uuid.UUID(identity['incarnation']).bytes)))
            reply=q.fetchone()[0];assert reply is not None
        return c
    for sender,target in ((51,l),(l,51)):
        c=session(sender,target)
        try:
            before=state(target)
            with c.cursor() as q:
                q.execute('SELECT partdist.pg_raft_rpc(%s)',(f'RV {before[1]+100} {sender} {before[5]} {before[1]} 0',))
                reply=q.fetchone()[0]
            after=state(target)
            assert reply.split()[1]=='0' and after[1]==before[1]
            report[f'vote_fence_{sender}_to_{target}']={'before':before,'reply':reply,'after':after};save()
        finally:c.close()
    # Commit identity49 without reading the caller result; independent observer verifies it.
    l=leader();c=conn(l,async_=True)
    try:
        while True:
            status=c.poll()
            if status==POLL_OK:break
            select.select([c.fileno()] if status==POLL_READ else [],[c.fileno()] if status==POLL_WRITE else [],[],1)
        q=c.cursor();q.execute(statement,p49)
        observer=next(n for n in (1,2,3) if n!=l);deadline=time.monotonic()+60
        while True:
            rows=sql(observer,'SELECT state,last_index FROM partdist.raft_node_identity_current WHERE node_id=49')
            if rows and rows[0][0]=='active':break
            if time.monotonic()>deadline:raise RuntimeError('reply-not-consumed activation did not commit')
            time.sleep(.3)
        report['reply_not_consumed']={'observer':observer,'projection':rows};save()
    finally:c.close()
    result49=sql(l,statement,p49)[0][0];assert result49['control_index']==rows[0][1]
    report['lost_reply_retry49']=result49;report['active49']=active(49,result49['control_index']);save()
    # Two activated nonvoters cannot replace either of the original majority.
    l=leader();stopped=[];before=state(l)
    try:
        for n in (1,2,3):
            if n!=l:ctl(n,'stop');stopped.append(n)
        before=state(l);reply=sql(l,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
        after=state(l);targets={n:state(n) for n in (49,51)}
        assert reply==0 and after[3]==before[3] and after[5]==before[5]+1
        assert all(s[5]==after[5] and s[3]==before[3] for s in targets.values())
        report['active_not_quorum']={'before':before,'reply':reply,'after':after,'targets':targets};save()
    finally:
        for n in stopped:ctl(n,'start')
    deadline=time.monotonic()+90
    while True:
        l=leader();r=sql(l,statement,p51)[0][0]
        if r.get('control_index')==index and state(l)[3]>=after[5]:break
        if time.monotonic()>deadline:raise RuntimeError('quorum did not reconcile prior tail')
        time.sleep(.3)
    report['final']=caught(state(l)[3],(1,2,3,49,51))
    report['gate_still_closed']=sql(l,'SELECT partdist.pg_raft_group_membership_change_supported(0)')[0][0] is False
    assert report['gate_still_closed'];report['passed']=True;save()
    print(json.dumps({'evidence':str(evidence),'activation51':report['activation51'],'activation49':result49,'final':report['final'],'passed':True}))
except BaseException as e:
    report['error']=repr(e);save();raise
