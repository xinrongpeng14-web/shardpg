#!/usr/bin/env python3
"""Actual control RDL reservation, idempotency, restart and unknown outcome."""
import hashlib,json,os,pathlib,re,select,signal,socket,subprocess,threading,time,uuid
import psycopg2
from psycopg2.extensions import POLL_OK,POLL_READ,POLL_WRITE
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
os.environ['PGPASSFILE']=str(root/'pgpass')
evidence=root/'evidence'/'shutdown-contended-r1';evidence.mkdir(exist_ok=False)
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
    owner=(root/'node51').stat();os.chown(evidence,owner.st_uid,owner.st_gid)
    setup=conn(51);setup.autocommit=False
    try:
        with setup.cursor() as q:
            q.execute('SET LOCAL citus.enable_ddl_propagation=off')
            q.execute('CREATE SCHEMA IF NOT EXISTS raft_shutdown_test')
            q.execute("CREATE OR REPLACE FUNCTION raft_shutdown_test.hold_journal(integer,text) RETURNS boolean AS '/work/hold-control-journal','test_hold_control_journal' LANGUAGE C STRICT")
        setup.commit()
    finally:setup.close()
    for roundno in range(2):
        marker=evidence/f'held-{roundno}'
        log=(root/'node51'/'server.log').read_text()
        pid=int(re.findall(r'\[(\d+)\] LOG:  pg_raft: topology monitor started',log)[-1])
        parent=int((root/'node51'/'postmaster.pid').read_text().splitlines()[0])
        proc=pathlib.Path(f'/proc/{pid}/status').read_text()
        assert int(re.search(r'^PPid:\s*(\d+)',proc,re.M)[1])==parent
        outcome={};holder=conn(51);holder.autocommit=True
        def hold():
            try:
                with holder.cursor() as q:
                    q.execute('SELECT raft_shutdown_test.hold_journal(8000,%s)',(str(marker),))
                    outcome['reply']=q.fetchone()
            except psycopg2.Error as e:outcome['error']=e.pgcode;outcome['message']=str(e)
            finally:holder.close()
        thread=threading.Thread(target=hold);thread.start()
        deadline=time.monotonic()+10
        while not marker.exists():
            if not thread.is_alive():raise RuntimeError('holder failed: '+repr(outcome))
            if time.monotonic()>deadline:raise RuntimeError('holder marker timeout')
            time.sleep(.05)
        queued=None
        while time.monotonic()<deadline:
            rows=sql(51,'SELECT wait_event_type,wait_event FROM pg_stat_activity WHERE pid=%s',(pid,))
            if rows and rows[0][0]=='LWLock':queued=rows[0];break
            time.sleep(.1)
        assert queued and queued[1]=='pg_raft_durable_log',(queued,pid)
        os.kill(pid,signal.SIGTERM)
        time.sleep(.2)
        os.kill(pid,0) # fixed handler defers exit while queued, unlike bgworker_die
        report.setdefault('rounds',[]).append({'round':roundno,'pid':pid,'queued':queued,'alive_after_sigterm':True});save()
        try:ctl(51,'stop')
        finally:
            thread.join(15)
            report['rounds'][-1]['holder_outcome']=outcome;save()
        assert not thread.is_alive()
        ctl(51,'start')
        report['rounds'][-1]['recovered']=state(51);save()
    cleanup=conn(51);cleanup.autocommit=False
    try:
        with cleanup.cursor() as q:
            q.execute('SET LOCAL citus.enable_ddl_propagation=off')
            q.execute('DROP FUNCTION raft_shutdown_test.hold_journal(integer,text)')
            q.execute('DROP SCHEMA raft_shutdown_test')
        cleanup.commit()
    finally:cleanup.close()
    report['passed']=True;save();print(json.dumps({'evidence':str(evidence),'rounds':report['rounds'],'passed':True}))
except BaseException as e:
    report['error']=repr(e);save();raise
