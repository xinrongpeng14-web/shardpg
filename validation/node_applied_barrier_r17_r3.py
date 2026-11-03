#!/usr/bin/env python3
"""Actual control RDL reservation, idempotency, restart and unknown outcome."""
import json,os,pathlib,select,socket,subprocess,time,uuid
import psycopg2
from psycopg2.extensions import POLL_OK,POLL_READ,POLL_WRITE
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
os.environ['PGPASSFILE']=str(root/'pgpass')
evidence=root/'evidence'/'node-applied-barrier-r17-r3';evidence.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
report={'scope':'actual control application lag refuses nonvoting identity activation; no membership or data migration','steps':[]}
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
try:
    prior=json.loads((root/'evidence'/'node-applied-barrier-r17-r2'/'result.json').read_text())
    assert prior['apply_lag_rejected']['code']=='55000'
    assert prior['activation']['state']=='outcome_unknown'
    report['resumes']='r2 unknown result; same UUID, resolve current leader before retry'
    report['prior_failure']=prior['error'];report['requests']=prior['requests'];save()
    pv=tuple(prior['requests']['activate']);deadline=time.monotonic()+120;observed=[]
    while True:
        l=leader()
        try:
            result=sql(l,statement,pv)[0][0];observed.append({'leader':l,'reply':result})
            report['retries']=observed;save()
            if result['state']=='control_committed':break
            assert result['state']=='outcome_unknown'
        except psycopg2.Error as e:
            observed.append({'leader':l,'code':e.pgcode,'message':e.diag.message_primary})
            report['retries']=observed;save()
            if e.pgcode!='55000':raise
        if time.monotonic()>deadline:raise RuntimeError('same-UUID activation outcome did not resolve')
        time.sleep(.5)
    report['activation']=result;final=result['control_index'];save()
    caught(final,(1,2,3,49,51,57))
    assert sql(57,'SELECT partdist.pg_raft_node_identity_status()')[0][0]['state']=='active'
    ctl(57,'stop');ctl(57,'start');report['restarted']=caught(final,(1,2,3,49,51,57))
    config=sql(57,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
    assert not config['local_voter'] and config['committed_voters']==[1,2,3]
    request=str(uuid.uuid4())
    report['unobserved_membership_request']=sql(l,'SELECT partdist.pg_raft_control_membership_request_status(%s::uuid)',(request,))[0][0]
    assert report['unobserved_membership_request']['state']=='not_observed_locally'
    assert report['unobserved_membership_request']['local_observation_only'] is True
    for name,args in (('add_learner',(57,request)),('promote_learner',(57,request)),('remove_voter',(3,request)),('finalize',(request,))):
        placeholders='%s::uuid' if name=='finalize' else '%s,%s::uuid'
        before=state(l)
        try:sql(l,f'SELECT partdist.pg_raft_control_{name}({placeholders})',args);raise AssertionError('unverified membership gate opened')
        except psycopg2.Error as e:assert e.pgcode=='0A000'
        assert state(l)[5]==before[5]
    report['passed']=True;save();print(json.dumps({'evidence':str(evidence),'activation':result,'final':report['restarted'],'passed':True}))
except BaseException as e:
    report['error']=repr(e);save();raise
