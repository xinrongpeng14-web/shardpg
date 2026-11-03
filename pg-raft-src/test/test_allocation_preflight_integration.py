#!/usr/bin/env python3
"""Allocation uniqueness and bad-input rejection on disposable PG only.

Requires RAFT_ALLOCATION_DSN and RAFT_ALLOCATION_PLACEMENT. This commits one
or more permanent Raft records; NEVER run against production. The placement
must already be an active node in this fixture.
"""
import json
import os
import sys
import threading
import uuid
import psycopg2


def main():
    dsn=os.environ.get('RAFT_ALLOCATION_DSN')
    placement=os.environ.get('RAFT_ALLOCATION_PLACEMENT')
    if not dsn or not placement:sys.exit('set RAFT_ALLOCATION_DSN and RAFT_ALLOCATION_PLACEMENT')
    placement=int(placement)
    c=psycopg2.connect(dsn);c.autocommit=True;q=c.cursor()
    q.execute('select state,cluster_size from partdist.pg_raft_group_status() where group_id=0')
    assert q.fetchone()==('leader',1), 'fixture must be a single-voter leader'
    q.execute('select partdist.pg_raft_cluster_uuid()');cluster=q.fetchone()[0]
    q.execute("select exists(select 1 from partdist.node_map where node_id=%s and status='active')",(placement,))
    assert q.fetchone()[0], 'placement must already be active'
    gid=81000000000000000+uuid.uuid4().int%1000000000000000
    p=dict(group_id=gid,cluster_uuid=cluster,generation=gid+1,placement_node=placement,change_id=str(uuid.uuid4()))

    def last():
        q.execute('select last_log_index from partdist.pg_raft_group_status() where group_id=0')
        return q.fetchone()[0]
    def propose(value):
        q.execute("select partdist.pg_raft_group_propose(0,'OP_GROUP_ALLOCATE',%s)",(json.dumps(value),))
        return q.fetchone()[0]
    def rejected(value,code):
        try:propose(value)
        except psycopg2.Error as e:assert e.pgcode==code,(e.pgcode,e)
        else:raise AssertionError('invalid allocation was accepted')

    before=last();bad=dict(p);del bad['cluster_uuid'];rejected(bad,'22023');assert last()==before
    bad=dict(p);bad['placement_node']=65534;rejected(bad,'55000');assert last()==before
    idx=propose(p);assert idx==before+1
    assert propose(p)==idx and last()==idx
    q.execute('BEGIN');q.execute('delete from partdist.raft_group_genesis where group_id=%s',(gid,))
    assert propose(p)==idx, 'committed retry must use journal, not caller SQL visibility'
    q.execute('ROLLBACK')
    bad=dict(p);bad['change_id']=str(uuid.uuid4());rejected(bad,'23505');assert last()==idx
    bad=dict(p);bad['group_id']+=1;bad['generation']+=1;rejected(bad,'23505');assert last()==idx
    q.execute('BEGIN');q.execute("update partdist.node_map set status='active' where node_id=%s",(placement,))
    bad=dict(p);bad['group_id']+=2;bad['generation']+=2;bad['change_id']=str(uuid.uuid4())
    rejected(bad,'25001');q.execute('ROLLBACK');assert last()==idx

    race=dict(p);race['group_id']+=3;race['generation']+=3;race['change_id']=str(uuid.uuid4())
    barrier=threading.Barrier(8);results=[];lock=threading.Lock()
    def run():
        client=psycopg2.connect(dsn);client.autocommit=True;cur=client.cursor();barrier.wait()
        try:
            cur.execute("select partdist.pg_raft_group_propose(0,'OP_GROUP_ALLOCATE',%s)",(json.dumps(race),))
            value=('ok',cur.fetchone()[0])
        except psycopg2.Error as e:value=('error',e.pgcode)
        with lock:results.append(value)
        client.close()
    threads=[threading.Thread(target=run) for _ in range(8)]
    for t in threads:t.start()
    for t in threads:t.join(30);assert not t.is_alive(), 'concurrent retry hung'
    result=propose(race)
    assert result==idx+1 and last()==idx+1,results
    assert all((kind=='ok' and value==result) or (kind=='error' and value=='55000')
               for kind,value in results),results
    c.close()
    print('allocation validation, committed retry, conflicting requests and concurrent idempotency passed')

if __name__=='__main__':main()
