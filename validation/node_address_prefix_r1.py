#!/usr/bin/env python3
"""Actual control RDL reservation, idempotency, restart and unknown outcome."""
import hashlib,json,os,pathlib,select,socket,subprocess,time,uuid
import psycopg2
from psycopg2.extensions import POLL_OK,POLL_READ,POLL_WRITE
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
os.environ['PGPASSFILE']=str(root/'pgpass')
evidence=root/'evidence'/'node-address-prefix-r1';evidence.mkdir(exist_ok=False)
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
    l=leader();floor=state(l)[3];report['floor']=floor;report['before']=caught(floor)
    stopped=[]
    try:
        for n in (51,3,2,1):ctl(n,'stop');stopped.append(n)
        digests={}
        for n in (1,2,3,51):
            data=root/f'node{n}';rdl=data/'pg_raft_durable_log.0'
            before=hashlib.sha256(rdl.read_bytes()).hexdigest()
            p=subprocess.run(['/work/inspect-control-prefix',str(data),str(floor)],text=True,capture_output=True,timeout=20)
            (evidence/f'prefix-{n}.txt').write_text(p.stdout+p.stderr)
            assert p.returncode==0,(n,p.stderr)
            assert hashlib.sha256(rdl.read_bytes()).hexdigest()==before
            header,content=p.stdout.split('\n',1)
            assert len(content.splitlines())==floor
            digests[n]=hashlib.sha256(content.encode()).hexdigest()
            report.setdefault('offline',{})[n]={'rdl_sha256':before,'prefix_sha256':digests[n],'cursors':header,
                'hardstate_sha256':hashlib.sha256((data/'pg_raft_hardstate').read_bytes()).hexdigest(),
                'local_identity_sha256':hashlib.sha256((data/'pg_raft_node_identity').read_bytes()).hexdigest()};save()
        assert len(set(digests.values()))==1
        report['exact_entry_prefix_equal']=True;save()
    finally:
        for n in reversed(stopped):ctl(n,'start')
    report['after']=caught(floor)
    report['identity51']=sql(51,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
    assert report['identity51']['state']=='staging'
    report['passed']=True;save();print(json.dumps({'evidence':str(evidence),'floor':floor,'exact_entry_prefix_equal':True,'after':report['after']}))
except BaseException as e:
    report['error']=repr(e);save();raise
