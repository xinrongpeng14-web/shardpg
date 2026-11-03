#!/usr/bin/env python3
"""Three-voter control apply/failure test for the marked disposable v8 fixture.

Commits Raft records and force-stops/restarts the current leader. Run ONLY
inside the explicitly isolated container after acquiring the fixture window.
Requires CONFIRM_DISPOSABLE_RAFT_TEST=1; all paths/ports are fixed to v8.
"""
import json
import os
from pathlib import Path
import subprocess
import time
import uuid
import psycopg2

ROOT=Path('/work/scale-e2e-v8')
BIN='/work/pg-install/bin/pg_ctl'
PORTS={1:18732,2:18733,3:18734}
SOCKET=str(ROOT/'socket')
OUT=ROOT/'evidence'/'control-apply-multivoter.json'


def save(evidence):
    OUT.write_text(json.dumps(evidence,indent=2,sort_keys=True)+'\n')


def conn(node):
    c=psycopg2.connect(host=SOCKET,port=PORTS[node],user='postgres',dbname='postgres',connect_timeout=2)
    c.autocommit=True
    return c


def status(c):
    with c.cursor() as q:
        q.execute('select state,current_term,leader_node_id,last_log_index,commit_index,last_applied,cluster_size '
                  'from partdist.pg_raft_group_status() where group_id=0')
        return q.fetchone()


def leader(nodes, timeout=30):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        found=[]
        for n in nodes:
            try:
                c=conn(n)
                try:
                    s=status(c)
                    if s and s[0]=='leader' and s[6]==3:found.append(n)
                finally:
                    c.close()
            except psycopg2.Error:
                pass
        if len(found)==1:return found[0]
        time.sleep(.3)
    raise AssertionError(('leader election timed out',nodes))


def row_and_cursor(c,gid,idx):
    with c.cursor() as q:
        q.execute('select last_applied,commit_index from partdist.pg_raft_group_status() where group_id=0')
        applied,commit=q.fetchone()
        q.execute('select exists(select 1 from partdist.raft_group_genesis where group_id=%s)',(gid,))
        visible=q.fetchone()[0]
        assert applied<idx or visible, ('applied ahead of committed SQL',idx,applied,visible)
        return applied,commit,visible


def converge(nodes,gid,idx,timeout=40):
    end=time.monotonic()+timeout;last={}
    while time.monotonic()<end:
        for n in nodes:
            try:
                c=conn(n);applied,commit,visible=row_and_cursor(c,gid,idx)
                with c.cursor() as q:
                    q.execute('select partdist.pg_raft_verify_group_allocation(%s)',(gid,))
                    proof=q.fetchone()[0]
                c.close();last[n]=(applied,commit,visible,proof)
            except psycopg2.Error as e:last[n]=str(e)
        if all(n in last and isinstance(last[n],tuple) and last[n][0]>=idx and last[n][1]>=idx and last[n][2] and last[n][3] for n in nodes):
            return last
        time.sleep(.3)
    raise AssertionError(('convergence timeout',gid,idx,last))


def payload(c):
    with c.cursor() as q:
        q.execute('select partdist.pg_raft_cluster_uuid()');cluster=q.fetchone()[0]
    gid=84000000000000000+uuid.uuid4().int%1000000000000000
    return gid,json.dumps(dict(group_id=gid,cluster_uuid=cluster,generation=gid+1,
                               placement_node=2,change_id=str(uuid.uuid4())))


def propose_open(c,p):
    q=c.cursor();q.execute('BEGIN')
    q.execute("select partdist.pg_raft_group_propose(0,'OP_GROUP_ALLOCATE',%s)",(p,))
    idx=q.fetchone()[0];assert idx>0,idx
    q.execute('select partdist.pg_raft_apply_committed()')
    assert q.fetchone()[0] is False, 'explicit transaction unexpectedly performed control apply'
    return q,idx


def main():
    assert os.getenv('CONFIRM_DISPOSABLE_RAFT_TEST')=='1'
    assert ROOT.resolve()==Path('/work/scale-e2e-v8') and (ROOT/'DISPOSABLE-SCALE-FIXTURE').is_file()
    evidence={};nodes=[1,2,3]
    for outcome in ('ROLLBACK','COMMIT'):
        ld=leader(nodes);c=conn(ld);gid,p=payload(c);q,idx=propose_open(c,p)
        xid='control_v8_'+uuid.uuid4().hex;q.execute('PREPARE TRANSACTION %s',(xid,))
        try:
            before={}
            for n in nodes:
                t=conn(n);before[n]=row_and_cursor(t,gid,idx);t.close()
            q.execute(outcome+' PREPARED %s',(xid,))
            evidence[outcome.lower()]={'leader':ld,'gid':gid,'index':idx,'before':before,
                                      'after':converge(nodes,gid,idx)}
            save(evidence)
        finally:
            c.close()

    # Hold one user transaction open: maintenance must not depend on its
    # commit or retain its apply claim.
    ld=leader(nodes);c=conn(ld);gid,p=payload(c);q,idx=propose_open(c,p)
    before_rollback=converge(nodes,gid,idx)
    q.execute('ROLLBACK');c.close()
    evidence['long_tx']={'leader':ld,'gid':gid,'index':idx,'before_rollback':before_rollback,
                         'after':converge(nodes,gid,idx)}
    save(evidence)

    # Block ONLY the old leader's SQL projection, commit the Raft descriptor,
    # then crash that PG process while the proposing SQL transaction remains
    # open. The other two voters must retain and apply the committed entry.
    old=leader(nodes);locker=conn(old);worker=conn(old);locker.autocommit=False
    lq=locker.cursor();lq.execute('LOCK TABLE partdist.raft_group_genesis IN ACCESS EXCLUSIVE MODE')
    gid,p=payload(worker);q,idx=propose_open(worker,p)
    check=conn(old)
    try:
        s=status(check);assert s[5]<idx,('leader unexpectedly applied while table locked',s,idx)
    finally:
        check.close()
    logfile=str(ROOT/('node%d-restart-control-apply.log'%old))
    evidence['crash_started']={'old_leader':old,'gid':gid,'index':idx};save(evidence)
    subprocess.run([BIN,'-D',str(ROOT/('node%d'%old)),'stop','-m','immediate'],check=True,timeout=20,
                   stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    try:
        try:locker.close();worker.close()
        except psycopg2.Error:pass
        survivors=[n for n in nodes if n!=old]
        new=leader(survivors,45);remaining=converge(survivors,gid,idx,45)
    finally:
        # Keep the disposable cluster usable even if a survivor check fails.
        subprocess.run([BIN,'-D',str(ROOT/('node%d'%old)),'-l',logfile,'start'],check=True,timeout=30,
                       stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    restored=converge(nodes,gid,idx,60)
    evidence['crash']={'old_leader':old,'new_leader':new,'gid':gid,'index':idx,
                       'survivors':remaining,'after_restart':restored}
    save(evidence)
    print('PASS v8 multi-voter control apply PREPARE, long transaction and leader crash:',OUT)

if __name__=='__main__':main()
