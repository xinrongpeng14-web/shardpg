#!/usr/bin/env python3
"""Failure/recovery tests only on the expressly marked disposable v8 fixture."""
import hashlib,json,os,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
os.environ['PGPASSFILE']=str(root/'pgpass')
evidence=root/'evidence'/'strict-v8-local-fault-r1';evidence.mkdir(exist_ok=False)
report={'scope':'partial identity loss, process restarts, quorum; not power-loss proof','steps':[]}
seq=0

def save(): (evidence/'result.json').write_text(json.dumps(report,indent=2,default=str))
def sql(n,q,args=()):
    c=psycopg2.connect(host='127.0.0.1',port=18731+n,user='postgres',dbname='postgres',connect_timeout=5)
    c.autocommit=True
    try:
        with c.cursor() as cur:
            cur.execute('SET statement_timeout=40000');cur.execute(q,args);return cur.fetchall()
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
    if p.returncode:raise RuntimeError(f'pg_ctl {action} {n}')
def hashes(n):
    d=root/f'node{n}'
    return {f:hashlib.sha256((d/f).read_bytes()).hexdigest() for f in ('pg_raft_hardstate','pg_raft_durable_log.0','pg_raft_seen','pg_raft_local_incarnation.history')}
def syncdir(p):
    fd=os.open(p,os.O_RDONLY|os.O_DIRECTORY)
    try:os.fsync(fd)
    finally:os.close(fd)
def leader(nodes):
    deadline=time.monotonic()+30
    while True:
        states={n:state(n) for n in nodes};leaders=[n for n,s in states.items() if s[0]=='leader']
        if len(leaders)==1 and all(s[0] in ('leader','follower') for s in states.values()):return leaders[0]
        if time.monotonic()>deadline:raise RuntimeError(repr(states))
        time.sleep(.2)
def converge(index,nodes):
    deadline=time.monotonic()+30
    while True:
        states={n:state(n) for n in nodes}
        if all(s[3]>=index and s[4]>=index for s in states.values()):return states
        if time.monotonic()>deadline:raise RuntimeError('did not converge: '+repr(states))
        time.sleep(.2)

target=3;d=root/'node3';guard=d/'pg_raft_node_identity.guard';backup=d/'pg_raft_node_identity.guard.fault-r1'
assert guard.is_file() and not backup.exists()
try:
    report['before']={n:state(n) for n in (1,2,3)};save()
    ctl(target,'stop');report['hash_before']=hashes(target)
    inode=guard.stat().st_ino;os.rename(guard,backup);syncdir(d)
    try:
        ctl(target,'start')
        s=state(target);report['missing_guard_state']=s
        assert s[0]=='identity_unavailable' and s[2]==0,s
        index=sql(target,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
        report['missing_guard_propose']=index;assert index==0
        good=leader((1,2));index=sql(good,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
        assert index>0;report['healthy_majority']=converge(index,(1,2));save()
        other=2 if good==1 else 1
        ctl(other,'stop')
        try:
            before=state(good);result=sql(good,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
            after=state(good);report['minority']={'before':before,'reply':result,'after':after}
            assert result==0 and after[3]==before[3],report['minority']
        finally:
            ctl(other,'start')
        ctl(target,'stop');report['hash_after']=hashes(target)
        assert report['hash_after']==report['hash_before'],'untrusted identity mutated persistent consensus history'
    finally:
        if (d/'postmaster.pid').exists():ctl(target,'stop')
        if backup.exists():
            assert not guard.exists();os.rename(backup,guard);syncdir(d);assert guard.stat().st_ino==inode
        ctl(target,'start')
    good=leader((1,2,3));index=sql(good,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
    assert index>0;report['recovered']=converge(index,(1,2,3));report['passed']=True;save()
    print(json.dumps({'evidence':str(evidence),'passed':True,'recovered':report['recovered']}))
except BaseException as e:
    report['error']=repr(e);save();raise
