#!/usr/bin/env python3
"""Actual control RDL reservation, idempotency, restart and unknown outcome."""
import hashlib,json,os,pathlib,select,socket,subprocess,time,uuid
import psycopg2
from psycopg2.extensions import POLL_OK,POLL_READ,POLL_WRITE
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
os.environ['PGPASSFILE']=str(root/'pgpass')
evidence=root/'evidence'/'node-address-fsync-r1';evidence.mkdir(exist_ok=False)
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
    l=leader();before=state(51);assert before[3]==before[4]==before[5]
    report['before_target']=before
    identity=sql(49,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
    args=(49,identity['system_identifier'],identity['incarnation'],'127.0.0.1',18749,str(uuid.uuid4()))
    report['request']=args;save()
    fault=evidence/'fault';fault.mkdir();owner=(root/'node51').stat();os.chown(fault,owner.st_uid,owner.st_gid)
    trigger=fault/'trigger';hit=fault/'hit'
    ctl(51,'stop')
    try:
        cmd=['runuser','-u','postgres','--','env','LD_PRELOAD=/work/node-address-fault.so',
             'SHARDPG_TEST_ISOLATED=1','SHARDPG_FAULT_MODE=dirty_fsync',
             'SHARDPG_FAULT_TARGET='+str(root/'node51'/'pg_raft_durable_log.0'),
             'SHARDPG_FAULT_TRIGGER='+str(trigger),'SHARDPG_FAULT_HIT='+str(hit),
             pg+'/pg_ctl','-D',str(root/'node51'),'-l',str(root/'node51'/'server.log'),'-w','-t','45','start']
        p=subprocess.run(cmd,text=True,capture_output=True,timeout=50)
        (evidence/'fault-start.log').write_text(p.stdout+p.stderr);assert p.returncode==0
        assert state(51)[3:]==before[3:]
        trigger.write_text('test-only fail next journal sync after a real write\n')
        # No synthetic follower RPC: actual leader proposes the address entry.
        l=leader();reply=sql(l,statement,args)[0][0];report['first_reply']=reply;save()
        deadline=time.monotonic()+40
        while not hit.exists():
            if time.monotonic()>deadline:raise RuntimeError('fault was not exercised')
            time.sleep(.3)
        report['fault_hit']=hit.read_text();target=state(51);report['failed_target']=target
        assert 'dirty_fsync' in report['fault_hit']
        assert target[0] in ('hardstate_error','identity_unavailable','log_unavailable'),target
        assert target[3]==before[3] and target[4]==before[4],target
        report['old_voters_progress']={n:state(n) for n in (1,2,3)};save()
        os.rename(trigger,fault/'trigger.disabled')
    finally:
        if trigger.exists():os.rename(trigger,fault/'trigger.disabled')
        if (root/'node51'/'postmaster.pid').exists():ctl(51,'stop')
        ctl(51,'start')
    # The exact same durable management request resolves after quorum/restart.
    deadline=time.monotonic()+60
    while True:
        l=leader();retry=sql(l,statement,args)[0][0]
        if retry['state']=='control_committed':break
        if time.monotonic()>deadline:raise RuntimeError('address outcome remains unknown')
        time.sleep(.3)
    report['retry']=retry;index=retry['control_index']
    if reply['state']=='control_committed':assert retry==reply
    report['recovered']=caught(index,(1,2,3,49,51))
    report['identities_after']={n:sql(n,'SELECT partdist.pg_raft_node_identity_status()')[0][0] for n in (49,51)}
    assert all(v['state']=='staging' for v in report['identities_after'].values())
    report['passed']=True;save();print(json.dumps({'evidence':str(evidence),'index':index,'fault_hit':report['fault_hit'],'recovered':report['recovered']}))
except BaseException as e:
    report['error']=repr(e);save();raise
