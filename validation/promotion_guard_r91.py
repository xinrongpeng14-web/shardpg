"""Install the production promotion proof path only in the marked fixture.

The original replica must not bypass its incomplete durable recovery request
because its SQL follower projection is zero. No row, route or peer repair.
"""
import hashlib
import json
import pathlib
import socket
import time
import psycopg2

root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-original-recovery-r91/result.json').read_text())['passed']
failed=json.loads((root/'evidence/original-replica-recovery-r89/result.json').read_text())
assert 'did not converge' in failed['error']
out=root/'evidence/promotion-guard-r91';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=()):
    call={'node':n,'sql':s if len(s)<1000 else 'install local_primary_recovery.sql','args':args,'at':time.time()}
    r['calls'].append(call);save()
    c=psycopg2.connect(host='127.0.0.1',port=18731+n if n<4 else 18700+n,user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=10,options='-c statement_timeout=120000 -c lock_timeout=3000',application_name='r91-promotion-guard');c.autocommit=True
    try:
        with c.cursor() as q:q.execute(s,args) if args else q.execute(s);call['result']=q.fetchall() if q.description else None;return call['result']
    except psycopg2.Error as e:call['error']={'code':e.pgcode,'message':e.diag.message_primary};raise
    finally:c.close();call['seconds']=time.time()-call['at'];save()
try:
    r['before']=sql(3,"SELECT partdist.pg_raft_membership_status(102013),partdist.pg_raft_group_committed_plsn(102013),partdist.get_follower_applied_part_lsn(26233),EXISTS(SELECT 1 FROM partdist.replay_status() WHERE shard=26233 AND armed)")[0]
    r['baseline_before']=sql(3,'SELECT partdist.shard_baseline_status(26233),partdist.replay_mapping_status(26233)')[0]
    assert r['before'][1]>0 and not r['before'][3]
    text=pathlib.Path('/source/pg-raft-src/sql/local_primary_recovery.sql').read_text()
    r['source_sha256']=hashlib.sha256(text.encode()).hexdigest()
    for n in (1,2,3,47,49,51,57):sql(n,text)
    r['guard']=sql(3,'SELECT partdist.pg_raft_promote_prepare_ex(102013,2000,false)')[0][0]
    assert r['guard'] in (-1,0), 'incomplete original recovery must not become service-ready'
    r['baseline_after']=sql(3,'SELECT partdist.shard_baseline_status(26233),partdist.replay_mapping_status(26233)')[0]
    assert r['baseline_before']==r['baseline_after']
    r['vacu_prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in (1,2,3,49)}
    assert all(v==('on',0) for v in r['vacu_prepared'].values())
    r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
    r['error']=repr(e);save();raise
