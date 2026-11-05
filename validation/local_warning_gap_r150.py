"""Observe the r150 peer-only recovery gap on an elected warned replica.
Call the real recovery worker entry point. Do not delete a warning or change
membership/data. This records a product gap, not successful recovery.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r150/result.json').read_text())['passed']
out=root/'evidence/local-warning-gap-r150';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
c=psycopg2.connect(host='127.0.0.1',port=18734,user='postgres',dbname='postgres',
    passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=300000 -c lock_timeout=2000',
    application_name='r150-local-warning-gap');c.autocommit=True
def sql(s):
    x={'sql':s,'at':time.time()};r['calls'].append(x);save()
    try:
        with c.cursor() as q:q.execute(s);x['rows']=q.fetchall();return x['rows']
    except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary};raise
    finally:x['seconds']=time.time()-x['at'];save()
try:
    m=sql('SELECT partdist.pg_raft_membership_status(102012)')[0][0]
    assert m['role']=='leader' and m['committed_voters']==[3,51]
    warning=sql('SELECT partdist.shard_divergence(26300::oid)')[0][0]
    assert warning is not None
    r['reply']=sql('SELECT partdist.reprovision_demoted(102012,0)')[0][0]
    r['warning_after']=sql('SELECT partdist.shard_divergence(26300::oid)')[0][0]
    assert r['reply'].startswith('not_needed') and r['warning_after']==warning
    r['known_gap_reproduced']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:c.close()
print(json.dumps({'known_gap_reproduced':r.get('known_gap_reproduced',False),'evidence':str(out)}))
