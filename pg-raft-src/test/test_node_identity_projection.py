#!/usr/bin/env python3
"""SQL projection behavior only; never an identity or Raft proof.

Requires RAFT_ALLOCATION_DSN and a disposable cluster with node_identity.sql
installed. All synthetic projection rows are rolled back before exit.
"""
import json, os, uuid
import psycopg2

conn=psycopg2.connect(os.environ['RAFT_ALLOCATION_DSN'])
cur=conn.cursor()
cur.execute('select partdist.pg_raft_cluster_uuid(), partdist.pg_raft_bootstrap_voters()')
cluster,voters=cur.fetchone()
ids=[int(x) for x in voters.split(',')]
cur.execute('select system_identifier::numeric from pg_control_system()')
base=int(cur.fetchone()[0])
assert len(ids)==1, 'this projection fixture expects one voter'
node=ids[0]
sid=base
inc=str(uuid.uuid4())
seed=[dict(node_id=node,system_identifier=str(sid),incarnation=inc)]
cur.execute('select count(*) from partdist.raft_node_identity_meta')
assert cur.fetchone()[0]==0, 'refuse to overwrite a projection'
def seed_call(value):
    cur.execute('select partdist.raft_seed_node_identity_projection(%s,%s::jsonb)',(cluster,json.dumps(value)))
    assert cur.fetchone()[0]
def apply(p,index,term=1):
    cur.execute('select partdist.raft_apply_node_identity(%s::jsonb,%s,%s)',(json.dumps(p),index,term))
    assert cur.fetchone()[0]
def reject(fn,sqlstate):
    cur.execute('savepoint bad')
    try:fn()
    except psycopg2.Error as exc:
        assert exc.pgcode==sqlstate,(exc.pgcode,str(exc))
        cur.execute('rollback to savepoint bad')
    else:raise AssertionError('invalid event was accepted')
seed_call(seed);seed_call(seed)
other=6 if node!=6 else 7
new_sid=base+1 if base<18446744073709551615 else base-1
stage=dict(kind='stage',cluster_uuid=cluster,node_id=other,system_identifier=str(new_sid),
           incarnation=str(uuid.uuid4()),request_id=str(uuid.uuid4()))
apply(stage,1);apply(stage,1)
changed=dict(stage);changed['node_id']=other+1
reject(lambda:apply(changed,1),'23505')
activate=dict(stage,kind='activate',request_id=str(uuid.uuid4()))
apply(activate,2)
retire=dict(stage,kind='retire',request_id=str(uuid.uuid4()))
apply(retire,3)
reject(lambda:apply(dict(stage,request_id=str(uuid.uuid4())),4),'23505')
replacement=dict(stage,system_identifier=str(new_sid-2),incarnation=str(uuid.uuid4()),request_id=str(uuid.uuid4()))
apply(replacement,4)
reject(lambda:apply(dict(activate,request_id=str(uuid.uuid4())),5),'55000')
cur.execute('select state,system_identifier from partdist.raft_node_identity_current where node_id=%s',(other,))
state,current_sid=cur.fetchone();assert state=='staging' and int(current_sid)==new_sid-2
conn.rollback()
cur.execute('select count(*) from partdist.raft_node_identity_meta')
assert cur.fetchone()[0]==0
conn.close()
print('node identity SQL transitions/idempotency/rollback passed; projection grants no votes')
