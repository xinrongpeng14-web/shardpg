"""Live existing-identity verification with native XID and rolled-back catalog changes.

Only a no-op identity-row UPDATE is attempted and always rolled back. Initial
bootstrap still rejects an explicit transaction before any durable mutation.
"""
import json
import pathlib
import socket
import psycopg2

root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-original-recovery-r91/result.json').read_text())['passed']
out=root/'evidence/recovery-catalog-xid-r91';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]}
c=psycopg2.connect(host='127.0.0.1',port=18733,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=90000 -c lock_timeout=3000',application_name='r91-catalog-xid')
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(s):
    x={'sql':s};r['calls'].append(x)
    try:
        with c.cursor() as q:q.execute(s);x['result']=q.fetchall() if q.description else None;return x['result']
    except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary};raise
    finally:save()
try:
    c.autocommit=True
    r['identity_before']=sql('SELECT partdist.pg_raft_local_incarnation_status(102010)')
    r['catalog_before']=sql('SELECT global_shard_id,local_oid,relfilenode,local_relname,logical_relid,xmin::text FROM partdist.shard_identity WHERE global_shard_id=102010')
    r['membership']=sql('SELECT partdist.pg_raft_membership_status(102010)')[0][0]
    assert r['membership']['role']=='leader' and r['membership']['committed_voters']==[2]
    c.autocommit=False
    sql('SELECT pg_current_xact_id()')
    r['existing_with_xid']=sql('SELECT partdist.pg_raft_group_local_primary_ready(102010,18038,partdist.pg_raft_group_committed_plsn(102010))')[0][0]
    assert r['existing_with_xid'] is True
    c.rollback()
    sql('UPDATE partdist.shard_identity SET relfilenode=relfilenode WHERE global_shard_id=102010')
    try:
        sql('SELECT partdist.pg_raft_group_local_primary_ready(102010,18038,partdist.pg_raft_group_committed_plsn(102010))')
        raise AssertionError('own uncommitted catalog row accepted')
    except psycopg2.Error as e:assert e.pgcode=='25001';r['own_catalog_rejected']=True
    finally:c.rollback()
    try:
        sql('SELECT partdist.pg_raft_group_bootstrap_allocated(102010)')
        raise AssertionError('bootstrap transaction guard bypassed')
    except psycopg2.Error as e:assert e.pgcode=='25001';r['bootstrap_guard_preserved']=True
    finally:c.rollback()
    c.autocommit=True
    r['identity_after']=sql('SELECT partdist.pg_raft_local_incarnation_status(102010)')
    r['catalog_after']=sql('SELECT global_shard_id,local_oid,relfilenode,local_relname,logical_relid,xmin::text FROM partdist.shard_identity WHERE global_shard_id=102010')
    assert r['identity_before']==r['identity_after'] and r['catalog_before']==r['catalog_after']
    assert sql('SELECT partdist.pg_raft_group_local_primary_ready(102010,18038,partdist.pg_raft_group_committed_plsn(102010))')[0][0] is True
    r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:r['error']=repr(e);save();raise
finally:c.rollback();c.close()
