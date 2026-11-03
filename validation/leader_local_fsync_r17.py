#!/usr/bin/env python3
"""Actual control RDL reservation, idempotency, restart and unknown outcome."""
import json,os,pathlib,select,socket,subprocess,time,uuid
import psycopg2
from psycopg2.extensions import POLL_OK,POLL_READ,POLL_WRITE
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
os.environ['PGPASSFILE']=str(root/'pgpass')
evidence=root/'evidence'/'leader-local-fsync-r17';evidence.mkdir(exist_ok=False)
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
    args=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/('node47.pgpass' if n==47 else 'pgpass')),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','45']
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
    l=leader();allnodes=(1,2,3,49,51,57);caught(state(l)[3],allnodes)
    failed_leader=l;offline=next(n for n in (1,2,3) if n!=l)
    keep=next(n for n in (1,2,3) if n not in (l,offline));stopped=set()
    report['scope']='real control leader NOOP local post-write fsync failure with one voter unavailable, then legal suffix conflict; not ParWAL business or power loss'
    report['nodes']={'failed_leader':l,'offline':offline,'keep':keep};save()
    fault=evidence/'fault';fault.mkdir();owner=(root/f'node{l}').stat();os.chown(fault,owner.st_uid,owner.st_gid)
    trigger=fault/'trigger';hit=fault/'hit'
    ctl(l,'stop');stopped.add(l);injected_running=False
    try:
        cmd=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),
             'LD_PRELOAD=/work/node-address-fault-r2.so','SHARDPG_TEST_ISOLATED=1','SHARDPG_FAULT_MODE=dirty_fsync',
             'SHARDPG_FAULT_TARGET='+str(root/f'node{l}'/'pg_raft_durable_log.0'),
             'SHARDPG_FAULT_TRIGGER='+str(trigger),'SHARDPG_FAULT_HIT='+str(hit),
             pg+'/pg_ctl','-D',str(root/f'node{l}'),'-l',str(root/f'node{l}'/'server.log'),'-w','-t','45','start']
        p=subprocess.run(cmd,text=True,capture_output=True,timeout=50)
        (evidence/'start-fault-leader.log').write_text(p.stdout+p.stderr);assert p.returncode==0
        stopped.remove(l);injected_running=True
        # Normal public campaign path, without rewriting peers/term/votes.
        assert sql(l,'SELECT partdist.pg_raft_group_campaign(0)')[0][0]
        deadline=time.monotonic()+60
        while True:
            states={n:state(n) for n in (1,2,3)}
            if states[l][0]=='leader' and all(s[0]=='follower' for n,s in states.items() if n!=l):break
            if time.monotonic()>deadline:raise RuntimeError('requested test leader did not win')
            time.sleep(.4)
        caught(state(l)[3],allnodes)
        ctl(offline,'stop');stopped.add(offline)
        before=state(l);assert before[3]==before[4]==before[5]
        report['before']=before;size=(root/f'node{l}'/'pg_raft_durable_log.0').stat().st_size
        trigger.write_text('test-only local leader journal fsync failure after append\n')
        try:reply=sql(l,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
        except psycopg2.Error as e:reply={'code':e.pgcode,'message':e.diag.message_primary}
        report['reply']=reply;save();assert isinstance(reply,dict) or reply==0
        assert hit.exists() and 'dirty_fsync' in hit.read_text();report['fault_hit']=hit.read_text()
        failed=state(l);follower=state(keep)
        report['failed_state']=failed;report['surviving_follower']=follower
        assert failed[0]=='hardstate_error' and failed[3:]==before[3:]
        assert follower[3]==before[3] and follower[5]==before[5]
        report['journal_size']={'before':size,'after':(root/f'node{l}'/'pg_raft_durable_log.0').stat().st_size}
        assert report['journal_size']['after']>size;save()
        os.rename(trigger,fault/'trigger.disabled')
        ctl(l,'stop');stopped.add(l);injected_running=False
        # Preserve failed append bytes without running a repairing reader on the original.
        for filename in ('pg_raft_durable_log.0','pg_raft_hardstate','pg_raft_hardstate.0'):
            path=root/f'node{l}'/filename
            if path.exists():(evidence/('failed-'+filename)).write_bytes(path.read_bytes())
        ctl(offline,'start');stopped.remove(offline)
        survivor_nodes=(keep,offline);new=leader(survivor_nodes)
        reply=sql(new,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")[0][0]
        report['replacement_proposal_reply']=reply;save()
        deadline=time.monotonic()+90
        while True:
            new=leader(survivor_nodes);replacement=state(new)
            if replacement[3]>=before[5]+1:break
            if time.monotonic()>deadline:raise RuntimeError('replacement suffix did not commit')
            time.sleep(.4)
        fresh=replacement[3]
        report['new_leader']={'node':new,'index':fresh,'state':replacement};save()
        assert replacement[1]>before[1]
        ctl(l,'start');stopped.remove(l)
        report['recovered']=caught(fresh,allnodes);save()
        # Read actual durable entries with nodes stopped, never infer history from raft_log SQL visibility.
        digests={}
        import hashlib
        for n in (1,2,3):
            ctl(n,'stop');stopped.add(n)
            p=subprocess.run(['/work/inspect-control-prefix',str(root/f'node{n}'),str(fresh)],text=True,capture_output=True,timeout=30)
            (evidence/f'prefix-{n}.txt').write_text(p.stdout);assert p.returncode==0,p.stderr
            entries=p.stdout.splitlines()[1:]
            assert int(entries[before[5]].split()[1])>before[1]
            digests[n]=hashlib.sha256(('\n'.join(entries)+'\n').encode()).hexdigest()
            ctl(n,'start');stopped.remove(n)
        assert len(set(digests.values()))==1;report['actual_prefix_sha256']=digests
        report['final']=caught(fresh,allnodes);save()
    finally:
        if trigger.exists():os.rename(trigger,fault/'trigger.disabled')
        # Restore only nodes still stopped/injected; do not repeat completed restarts.
        if injected_running and (root/f'node{failed_leader}'/'postmaster.pid').exists():
            ctl(failed_leader,'stop');stopped.add(failed_leader)
        for n in sorted(stopped):ctl(n,'start')
    report['passed']=True;save()
    print(json.dumps({'evidence':str(evidence),'fault_hit':report['fault_hit'],'new_leader':report['new_leader'],'final':report['final'],'passed':True}))
except BaseException as e:
    report['error']=repr(e);save();raise
