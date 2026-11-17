"""Actual before/after native finish discovery, in a copied stopped fixture.

No vote/configuration/data group is manufactured. The original GID remains
prepared: a correct native verifier must refuse its unproved decision. Only
the receiving SQL function is upgraded in this new disposable PGDATA.
"""
import ctypes
import hashlib
import json
import os
from pathlib import Path
import pwd
import shutil
import socket
import subprocess
import sys
import time

import psycopg2

assert socket.gethostname()=='118ac2a4668c'
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert ctypes.CDLL(None).prctl(36,1,0,0,0)==0
expected=json.load(sys.stdin)
base=Path('/work/scale-e2e-v8/normal-current-afa936b')
source=base/'driver-replay-r21/data';root=base/'driver-delivery-upgrade-r1';data=root/'data'
prefix=base/'driver-kernel-r5/install'
assert not root.exists() and not (source/'postmaster.pid').exists()
assert json.loads((source.parent/'result.json').read_text())['passed']
assert not list((source/'pg_tblspc').iterdir()) and not any(p.is_symlink() for p in source.rglob('*'))
source_hash=hashlib.sha256((source/'global/pg_control').read_bytes()).hexdigest()
root.mkdir();started=False;connection=None
result={'passed':False,'scope':'Real native completion discovery only; no positive final/quorum/business authorization.','queries':[],'commands':[],'source_control_sha256':source_hash}


def save(): (root/'result.json').write_text(json.dumps(result,indent=2))


def processes():
    out={'postgres':[],'zombies':[]}
    for p in Path('/proc').glob('[0-9]*/status'):
        try:s=p.read_text();name=(p.parent/'comm').read_text().strip()
        except FileNotFoundError:continue
        if name=='postgres':out['postgres'].append(int(p.parent.name))
        if 'State:\tZ' in s:out['zombies'].append(int(p.parent.name))
    return out


def command(args,name,check=True):
    args=['runuser','-u','postgres','--']+list(map(str,args))
    r=subprocess.run(args,capture_output=True,text=True,timeout=50)
    (root/(name+'.stdout')).write_text(r.stdout);(root/(name+'.stderr')).write_text(r.stderr)
    result['commands'].append({'command':args,'name':name,'code':r.returncode});save()
    if check:assert not r.returncode,(name,r.stderr)
    return r


def query(statement,args=None):
    with connection.cursor() as c:
        c.execute(statement,args);rows=c.fetchall() if c.description else None
    result['queries'].append({'sql':statement,'parameters':args,'rows':rows});save()
    return rows


def proof():
    return query('SELECT partdist.native_prepared_branch_proof(%s)',('shardpg_fc_81_11_1',))[0][0]['native']


try:
    assert not any(processes().values()),processes()
    shutil.copytree(source,data)
    account=pwd.getpwnam('postgres')
    for p in [data,*data.rglob('*')]:os.chown(p,account.pw_uid,account.pw_gid)
    log=root/'server.log';log.touch();os.chown(log,account.pw_uid,account.pw_gid)
    command([prefix/'bin/pg_ctl','-D',data,'-l',log,'-w','-t','30','-o',
             '-p 19425 -h 127.0.0.1 -c shared_preload_libraries=citus,pg_partdist','start'],'start')
    started=True
    connection=psycopg2.connect(host='127.0.0.1',port=19425,user='postgres',dbname='postgres');connection.autocommit=True
    actual=query("SELECT prosrc FROM pg_proc WHERE oid='partdist.dtx_finish_decision(bigint,bigint,integer,bigint)'::regprocedure")[0][0]
    assert hashlib.sha256(actual.encode()).hexdigest()==expected['old_receiver_body_sha256']
    result['old_receiver_commit']=expected['old_receiver_commit']
    result['old_receiver_body_sha256']=expected['old_receiver_body_sha256']
    assert query("SELECT count(*) FROM partdist.dtx_participant WHERE dtxid IN (81,82)")==[(0,)]
    assert query('SELECT partdist.dtx_pending_exists(81)')==[(False,)]
    before=proof()
    assert query('SELECT partdist.dtx_finish_decision(81,11,1,42)')==[(True,)]
    assert query("SELECT count(*) FROM pg_prepared_xacts WHERE gid='shardpg_fc_81_11_1'")==[(1,)]
    assert query('SELECT count(*) FROM public.driver_vote_original')==[(0,)]
    result['old_receiver_false_completion_reproduced']=True;save()
    text=Path('/source/pg-partdist-src/sql/first_shard_coordinator.sql').read_text()
    start=text.index('CREATE OR REPLACE FUNCTION partdist.dtx_finish_decision(')
    end=text.index('END $$;',start)+len('END $$;')
    replacement=text[start:end]
    result['new_receiver_definition_sha256']=hashlib.sha256(replacement.encode()).hexdigest()
    query(replacement)
    assert query("SELECT partdist.pg_raft_recovery_database_binding()->>'state'")==[('unavailable',)]
    for args in [(81,11,1,42),(81,11,2,0),(82,11,2,0)]:
        assert query('SELECT partdist.dtx_finish_decision(%s,%s,%s,%s)',args)==[(False,)]
    after=proof()
    assert after['full_xid']==before['full_xid'] and after['digest']==before['digest']
    assert query("SELECT count(*) FROM pg_prepared_xacts WHERE gid='shardpg_fc_81_11_1'")==[(1,)]
    assert query('SELECT count(*) FROM public.driver_vote_original')==[(0,)]
    assert hashlib.sha256((source/'global/pg_control').read_bytes()).hexdigest()==source_hash
    result.update(passed=True,original=before,new_receiver_retains_unknown_finish=True,old_fixture_unchanged=True,
                  positive_sealed_finish_accepted=False)
finally:
    if connection is not None:connection.close()
    if started or processes()['postgres']:
        r=command([prefix/'bin/pg_ctl','-D',data,'-w','-t','30','-m','fast','stop'],'stop',False)
        if r.returncode:command([prefix/'bin/pg_ctl','-D',data,'-w','-t','15','-m','immediate','stop'],'stop-immediate',False)
    for _ in range(100):
        while True:
            try:
                pid,_=os.waitpid(-1,os.WNOHANG)
                if not pid:break
            except ChildProcessError:break
        if not any(processes().values()):break
        time.sleep(.05)
    result['cleanup']=processes();save()
    print(json.dumps({'passed':result['passed'],'scope':result['scope'],'cleanup':result['cleanup']}))
