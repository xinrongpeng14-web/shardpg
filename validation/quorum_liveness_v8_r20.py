#!/usr/bin/env python3
"""Real current-term positive ACK health with three voters and active nonvoters."""
import json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
evidence=root/'evidence'/'quorum-liveness-r20';evidence.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,49:18749,51:18751,57:18757}
report={'scope':'real advisory quorum liveness, not joint membership mutation','steps':[]};stopped=set();seq=0
def save():(evidence/'result.json').write_text(json.dumps(report,indent=2))
def sql(n,q):
    c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=5);c.autocommit=True
    try:
        with c.cursor() as cur:
            cur.execute('SET statement_timeout=10000');cur.execute(q);return cur.fetchall()
    finally:c.close()
def health(n,exclude=0):
    return sql(n,'SELECT partdist.pg_raft_group_quorum_alive_excl(0,%d)'%exclude)[0][0]
def state(n):return sql(n,'SELECT state,current_term,leader_node_id,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
def wait_leader(nodes):
    end=time.monotonic()+90
    while True:
        states={n:state(n) for n in nodes};leaders=[n for n,s in states.items() if s[0]=='leader']
        if len(leaders)==1 and all(s[0] in ('leader','follower') for s in states.values()) and health(leaders[0]):return leaders[0]
        if time.monotonic()>end:raise RuntimeError(('no healthy leader',states))
        time.sleep(.5)
def ctl(n,action):
    global seq
    seq+=1
    cmd=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','45']
    cmd+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start']
    p=subprocess.run(cmd,text=True,capture_output=True,timeout=50)
    (evidence/f'{seq}-{action}-{n}.log').write_text(p.stdout+p.stderr)
    report['steps'].append({'action':action,'node':n,'code':p.returncode});save();assert p.returncode==0
    if action=='stop':stopped.add(n)
    else:stopped.discard(n)
try:
    l=wait_leader((1,2,3));report['initial_leader']=l
    report['initial']={n:{'state':state(n),'health':health(n)} for n in ports}
    assert report['initial'][l]['health'] is True and all(v['health'] is False for n,v in report['initial'].items() if n!=l)
    offline=next(n for n in (1,2,3) if n!=l);ctl(offline,'stop')
    live=[n for n in (1,2,3) if n!=offline];l=wait_leader(live);other=next(n for n in live if n!=l)
    # Wait until the stopped voter's old ACK is expired or superseded by failure.
    end=time.monotonic()+40
    while health(l,other):
        if time.monotonic()>end:raise RuntimeError('offline voter or nonvoter counted in excluded quorum')
        time.sleep(.5)
    report['one_offline']={'leader':l,'offline':offline,'quorum':health(l),'exclude_live_other':health(l,other),'exclude_self':health(l,l)}
    assert report['one_offline']['quorum'] is True
    assert report['one_offline']['exclude_live_other'] is False and report['one_offline']['exclude_self'] is False
    ctl(other,'stop')
    end=time.monotonic()+40
    while health(l):
        if time.monotonic()>end:raise RuntimeError('active nonvoters formed a quorum')
        time.sleep(.5)
    report['two_offline']={n:{'state':state(n),'health':health(n)} for n in (l,49,51,57)};save()
    assert all(v['health'] is False for v in report['two_offline'].values())
    for n in sorted(stopped):ctl(n,'start')
    l=wait_leader((1,2,3));report['restored_leader']=l;report['restored']={n:state(n) for n in ports}
    report['passed']=True;save();print(json.dumps(report))
except BaseException as e:
    report['error']=repr(e);save();raise
finally:
    for n in sorted(stopped):ctl(n,'start')
