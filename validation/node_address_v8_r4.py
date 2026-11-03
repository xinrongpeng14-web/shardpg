#!/usr/bin/env python3
"""Actual control RDL reservation, idempotency, restart and unknown outcome."""
import json,os,pathlib,select,socket,subprocess,time,uuid
import psycopg2
from psycopg2.extensions import POLL_OK,POLL_READ,POLL_WRITE
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
os.environ['PGPASSFILE']=str(root/'pgpass')
evidence=root/'evidence'/'node-address-v8-r4';evidence.mkdir(exist_ok=False)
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
    prior=json.loads((root/'evidence'/'node-address-v8-r3'/'result.json').read_text())
    first=json.loads((root/'evidence'/'node-address-v8-r1'/'result.json').read_text())
    assert prior['passive_sender_refused'] and prior['passive_vote_refused']['reply'].split()[1]=='0'
    assert prior['configured_addresses_after']==first['configured_addresses_before']
    report['resumes']='r3 only failed integer-key vs JSON string-key comparison; no fault injection repeated'
    args=tuple(prior['request']);l=leader()
    reply=sql(l,statement,args)[0][0]
    assert reply==first['first'];report['retry']=reply
    report['final']=caught(state(l)[3])
    report['configured_addresses_after']={str(n):sql(n,"SELECT current_setting('pg_raft.peers')")[0][0] for n in ports}
    assert report['configured_addresses_after']==first['configured_addresses_before']
    report['metadata_counts']=sql(1,"SELECT (SELECT count(*) FROM partdist.node_map WHERE node_id=51),(SELECT count(*) FROM pg_dist_node WHERE nodeport=18751)")
    assert report['metadata_counts']==[(0,0)]
    assert sql(1,'SELECT partdist.pg_raft_group_membership_change_supported(0)')[0][0] is False
    report['passed']=True;save();print(json.dumps({'evidence':str(evidence),'reply':reply,'final':report['final']}))
except BaseException as e:
    report['error']=repr(e);save();raise
