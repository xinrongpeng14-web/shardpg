#!/usr/bin/env python3
"""Actual control RDL reservation, idempotency, restart and unknown outcome."""
import json,os,pathlib,select,socket,subprocess,time,uuid
import psycopg2
from psycopg2.extensions import POLL_OK,POLL_READ,POLL_WRITE
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
os.environ['PGPASSFILE']=str(root/'pgpass')
evidence=root/'evidence'/'node-stage-v8-r1';evidence.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751}
report={'scope':'STAGING identity reservations only; does not grant membership or peer admission','steps':[]}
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
statement='SELECT partdist.pg_raft_stage_node_identity(%s,%s,%s::uuid,%s::uuid)'
try:
    l=leader();p51=params(51,str(uuid.uuid4()));report['request51']=p51;save()
    r=sql(l,statement,p51)[0][0];report['first']=r
    assert r['state']=='control_committed' and r['voting_granted'] is False,r
    index=r['control_index'];report['projection51']=projected(51,index)
    tail=state(l)[5]
    assert sql(l,statement,p51)[0][0]==r and state(l)[5]==tail
    for label,p in [('reused_request',(49,*p51[1:])),('duplicate_identity',(*p51[:3],str(uuid.uuid4())))]:
        try:sql(l,statement,p);raise AssertionError(label+' accepted')
        except psycopg2.Error as e:report[label]={'sqlstate':e.pgcode,'message':e.diag.message_primary}
        assert state(l)[5]==tail
    c=conn(l)
    try:
        with c.cursor() as cur:
            try:cur.execute(statement,p51);raise AssertionError('explicit transaction accepted')
            except psycopg2.Error as e:assert e.pgcode=='25001';report['transaction_rejected']=e.pgcode
        c.rollback()
    finally:c.close()
    assert state(l)[5]==tail
    report['target51_still_unadmitted']=sql(51,'SELECT partdist.pg_raft_node_identity_status()')[0][0]['state']
    assert report['target51_still_unadmitted']=='not_admitted'
    ctl(l,'stop')
    try:
        new=leader(tuple(n for n in (1,2,3) if n!=l))
        assert sql(new,statement,p51)[0][0]==r;report['leader_after_exit']=new
    finally:ctl(l,'start')
    projected(51,index)
    # Execute asynchronously but never consume its result. Independently
    # observe durable committed/applied state, then drop the client socket.
    l=leader();p49=params(49,str(uuid.uuid4()));report['request49']=p49;save()
    c=conn(l,async_=True)
    try:
        deadline=time.monotonic()+10
        while True:
            poll=c.poll()
            if poll==POLL_OK:break
            if time.monotonic()>deadline:raise RuntimeError('async connect timeout')
            select.select([c] if poll==POLL_READ else [],[c] if poll==POLL_WRITE else [],[],.2)
        cur=c.cursor();cur.execute(statement,p49)
        deadline=time.monotonic()+30
        observer=next(n for n in (1,2,3) if n!=l)
        while True:
            rows=sql(observer,'SELECT state,last_index FROM partdist.raft_node_identity_current WHERE node_id=49')
            if rows and rows[0][0]=='staging':break
            if time.monotonic()>deadline:raise RuntimeError('lost-reply operation did not commit')
            time.sleep(.3)
        report['reply_not_consumed']={'observer':observer,'projection':rows}
    finally:c.close()
    same=sql(l,statement,p49)[0][0];assert same['control_index']==rows[0][1]
    report['lost_reply_retry']=same;projected(49,same['control_index'])
    # Remove both followers: append may persist, but no quorum success.
    p47=params(47,str(uuid.uuid4()));report['request47']=p47;save()
    others=[n for n in (1,2,3) if n!=l];stopped=[]
    try:
        for n in others:ctl(n,'stop');stopped.append(n)
        before=state(l);unknown=sql(l,statement,p47)[0][0];after=state(l)
        report['no_quorum']={'before':before,'reply':unknown,'after':after}
        assert unknown['state']=='outcome_unknown' and before[3]==after[3] and after[5]==before[5]+1
        try:sql(l,statement,p47);raise AssertionError('uncommitted retry claimed success')
        except psycopg2.Error as e:
            assert e.pgcode=='55000';report['uncommitted_retry']=e.diag.message_primary
        assert state(l)[5]==after[5]
    finally:
        for n in stopped:ctl(n,'start')
    l=leader()
    barrier=sql(l,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0];assert barrier>0
    final=sql(l,statement,p47)[0][0];assert final['state']=='control_committed'
    report['quorum_recovered_retry']=final;report['projection47']=projected(47,final['control_index'])
    report['final_states']={n:state(n) for n in (1,2,3)}
    report['gate_still_closed']=sql(l,'SELECT partdist.pg_raft_group_membership_change_supported(0)')[0][0] is False
    assert report['gate_still_closed'];report['passed']=True;save()
    print(json.dumps({'evidence':str(evidence),'passed':True,'first':r,'lost_reply_retry':same,'recovered':final}))
except BaseException as e:
    report['error']=repr(e);save();raise
