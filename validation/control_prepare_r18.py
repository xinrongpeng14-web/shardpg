#!/usr/bin/env python3
"""Real three-voter control journal vs SQL PREPARE/rollback; process crash only."""
import hashlib,json,os,pathlib,socket,subprocess,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
evidence=root/'evidence'/'control-prepare-r18';evidence.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,49:18749,51:18751,57:18757}
report={'scope':'control NOOP descriptor independent of caller SQL transaction; process crash, not power loss or business ParWAL','steps':[],'cases':[]}
seq=0;stopped=set();txn=None
def save(): (evidence/'result.json').write_text(json.dumps(report,indent=2,default=str))
def conn(n):
    c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',connect_timeout=5,passfile=str(root/'pgpass'))
    c.autocommit=True;return c
def query(c,q,args=()):
    with c.cursor() as cur:
        cur.execute(q,args);return cur.fetchall() if cur.description else []
def sql(n,q,args=()):
    c=conn(n)
    try:
        query(c,'SET statement_timeout=30000');return query(c,q,args)
    finally:c.close()
def state(n):return sql(n,'SELECT state,current_term,leader_node_id,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
def ctl(n,action,mode='fast'):
    global seq
    seq+=1
    args=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','45']
    args+=['-m',mode,'stop'] if action=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start']
    p=subprocess.run(args,text=True,capture_output=True,timeout=50)
    (evidence/f'{seq:02}-{action}-{n}-{mode}.log').write_text(p.stdout+p.stderr)
    report['steps'].append({'step':f'{action}-{n}-{mode}','code':p.returncode});save()
    assert p.returncode==0,(n,action,p.stdout,p.stderr)
    if action=='stop':stopped.add(n)
    else:stopped.discard(n)
def leader():
    end=time.monotonic()+90
    while True:
        states={n:state(n) for n in (1,2,3)}
        winners=[n for n,v in states.items() if v[0]=='leader']
        if len(winners)==1 and all(v[0] in ('leader','follower') for v in states.values()):return winners[0]
        if time.monotonic()>end:raise RuntimeError(('no stable leader',states))
        time.sleep(.4)
def caught(index):
    end=time.monotonic()+180
    while True:
        states={n:state(n) for n in ports};report['latest_states']=states;save()
        if all(s[3]>=index and s[4]>=index for s in states.values()):return states
        if time.monotonic()>end:raise RuntimeError(('prefix not converged',states))
        time.sleep(.5)
def mirror(n,index):return sql(n,'SELECT count(*) FROM partdist.raft_log WHERE group_id=0 AND log_index=%s',(index,))[0][0]
def prefix(n,index,label):
    p=subprocess.run(['/work/inspect-control-prefix',str(root/f'node{n}'),str(index)],text=True,capture_output=True,timeout=30)
    (evidence/(label+'.txt')).write_text(p.stdout+p.stderr);assert p.returncode==0
    return p.stdout.splitlines()[1:]
try:
    for outcome in ('ROLLBACK','COMMIT'):
        l=leader();caught(state(l)[3]);followers=[n for n in (1,2,3) if n!=l]
        keep,offline=followers;ctl(offline,'stop')
        case={'outcome':outcome,'leader':l,'keep':keep,'offline':offline,'gid':'rdl_prepare_r18_'+uuid.uuid4().hex}
        report['cases'].append(case);save()
        txn=conn(l);query(txn,'BEGIN');query(txn,'SET LOCAL statement_timeout=30000')
        index=query(txn,"SELECT partdist.pg_raft_group_propose(0,'OP_NOOP',%s)",(json.dumps({'probe':case['gid']}),))[0][0]
        case['index']=index;save();assert index>0
        case['sql_visibility']={'own':query(txn,'SELECT count(*) FROM partdist.raft_log WHERE group_id=0 AND log_index=%s',(index,))[0][0],
                                'other_local':mirror(l,index),'follower':mirror(keep,index)}
        assert case['sql_visibility']['own']==1 and case['sql_visibility']['other_local']==0
        query(txn,'PREPARE TRANSACTION %s',(case['gid'],));txn.close();txn=None
        case['prepared']=sql(l,'SELECT gid FROM pg_prepared_xacts WHERE gid=%s',(case['gid'],));save();assert len(case['prepared'])==1
        end=time.monotonic()+90
        while state(keep)[3]<index:
            if time.monotonic()>end:raise RuntimeError('follower has not learned committed index')
            time.sleep(.3)
        ctl(keep,'stop');ctl(l,'stop','immediate')
        # Preserve authoritative persisted bytes before a recovery reader can synchronize them.
        for name in ('pg_raft_durable_log.0','pg_raft_hardstate','pg_raft_hardstate.0'):
            path=root/f'node{l}'/name
            if path.exists():(evidence/(outcome+'-crash-'+name)).write_bytes(path.read_bytes())
        ctl(l,'start')
        case['after_crash']=state(l);case['invisible_after_crash']=mirror(l,index)
        assert case['after_crash'][0] not in ('log_unavailable','hardstate_error') and case['after_crash'][3]>=index
        assert case['invisible_after_crash']==0
        assert sql(l,'SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s',(case['gid'],))[0][0]==1
        sql(l,outcome+' PREPARED %s',(case['gid'],))
        case['resolved']=True;case['mirror_after_resolution']=mirror(l,index);save()
        assert sql(l,'SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s',(case['gid'],))[0][0]==0
        # Normal stop for a direct comparison: SQL rollback must not remove the actual journal entry.
        ctl(l,'stop');local=prefix(l,index,outcome+'-leader-prefix')
        remote=prefix(keep,index,outcome+'-follower-prefix')
        assert local==remote and len(local)==index
        case['prefix_sha256']=hashlib.sha256(('\n'.join(local)+'\n').encode()).hexdigest();save()
        for n in (l,keep,offline):ctl(n,'start')
        case['recovered']=caught(index);case['new_leader']=leader();save()
    report['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(evidence),'cases':report['cases']}))
except BaseException as e:
    report['error']=repr(e);save();raise
finally:
    if txn is not None:txn.close()
    # Unresolved prepared transactions are retained as evidence for an explicit resume.
    for n in sorted(stopped):ctl(n,'start')
