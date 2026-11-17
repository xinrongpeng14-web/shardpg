"""Upgrade an offline native component fixture using a new private PGDATA.

Only the designated disposable container is allowed. The old fixture stays
stopped and unchanged. This is format/finish-policy upgrade verification,
not PGDATA rollback, node clone safety, Raft admission or business acceptance.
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
import time

import psycopg2

assert socket.gethostname()=='118ac2a4668c'
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert ctypes.CDLL(None).prctl(36,1,0,0,0)==0
base=Path('/work/scale-e2e-v8/normal-current-afa936b')
source=base/'driver-replay-r20/data'
root=base/'native-policy-upgrade-r1';data=root/'data'
prefix=base/'driver-kernel-r5/install'
assert json.loads((prefix.parent/'status.json').read_text())['stage']=='complete'
assert not root.exists() and not (source/'postmaster.pid').exists()
assert (source/'PG_VERSION').read_text().strip()=='16'
assert not list((source/'pg_tblspc').iterdir())
assert not any(p.is_symlink() for p in source.rglob('*'))
old=json.loads((source.parent/'result.json').read_text())
assert old['passed'] and 'native_prepared_finish_policy_version' not in old['protocol_status']
gid='shardpg_fc_81_11_1'
proofs=[q['rows'][0][0]['native'] for q in old['queries'] if
        q['sql']=='SELECT partdist.native_prepared_branch_proof(%s)' and q.get('parameters')==[gid] and 'rows' in q]
assert proofs
expected=proofs[-1]
source_hash=hashlib.sha256((source/'global/pg_control').read_bytes()).hexdigest()
root.mkdir()
result={'passed':False,'scope':'Offline upgrade copy of existing native prepared state only; no rollback/clone/Raft/business claim.','queries':[],'commands':[],'source':str(source),'source_control_sha256':source_hash,'expected':expected}
started=False;connection=None


def processes():
    found={'postgres':[],'zombies':[]}
    for p in Path('/proc').glob('[0-9]*/status'):
        try:status=p.read_text();name=(p.parent/'comm').read_text().strip()
        except FileNotFoundError:continue
        if name=='postgres':found['postgres'].append(int(p.parent.name))
        if 'State:\tZ' in status:found['zombies'].append(int(p.parent.name))
    return found


def save(): (root/'result.json').write_text(json.dumps(result,indent=2))


def command(argv,name,check=True):
    argv=['runuser','-u','postgres','--']+list(map(str,argv))
    done=subprocess.run(argv,capture_output=True,text=True,timeout=50)
    (root/(name+'.stdout')).write_text(done.stdout);(root/(name+'.stderr')).write_text(done.stderr)
    result['commands'].append({'command':argv,'name':name,'code':done.returncode});save()
    if check:assert not done.returncode,(name,done.stderr)
    return done


def query(statement,args=None,reject=None):
    item={'sql':statement,'parameters':args};result['queries'].append(item)
    try:
        with connection.cursor() as c:
            c.execute(statement,args);rows=c.fetchall() if c.description else None
            item['rows']=rows;save();assert reject is None
            return rows
    except psycopg2.Error as e:
        item.update(sqlstate=e.pgcode,error=str(e));save()
        if reject:assert e.pgcode==reject,(reject,e.pgcode,str(e));return
        raise


try:
    assert not any(processes().values()),processes()
    shutil.copytree(source,data)
    account=pwd.getpwnam('postgres')
    for p in [data,*data.rglob('*')]:os.chown(p,account.pw_uid,account.pw_gid)
    log=root/'server.log';log.touch();os.chown(log,account.pw_uid,account.pw_gid)
    for stage in ['first-new-kernel-start','new-kernel-normal-restart']:
        command([prefix/'bin/pg_ctl','-D',data,'-l',log,'-w','-t','30','-o',
                 '-p 19424 -h 127.0.0.1 -c shared_preload_libraries=citus','start'],stage)
        started=True
        connection=psycopg2.connect(host='127.0.0.1',port=19424,user='postgres',dbname='postgres');connection.autocommit=True
        before=query('SELECT partdist.native_prepared_driver_proof(%s)',(gid,))[0][0]
        for field in ['gid','full_xid','digest','system_identifier','database_oid']:
            assert before['native'][field]==expected[field],(field,before['native'],expected)
        status=query('SELECT partdist.dtx_driver_protocol_status()')[0][0]
        assert status['native_prepared_finish_policy_version']==1 and not status['native_prepared_finish_ready']
        for terminal in ['COMMIT','ROLLBACK']:
            query(terminal+' PREPARED %s',(gid,),reject='55000')
            assert 'requires its durable decision verifier' in result['queries'][-1]['error']
        after=query('SELECT partdist.native_prepared_driver_proof(%s)',(gid,))[0][0]
        assert after['native']['digest']==before['native']['digest'] and after['manifest_frame']==before['manifest_frame']
        assert query('SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s',(gid,))==[(1,)]
        assert query('SELECT count(*) FROM public.driver_vote_original')==[(0,)]
        connection.close();connection=None
        command([prefix/'bin/pg_ctl','-D',data,'-w','-t','30','-m','fast','stop'],stage+'-stop');started=False
        while True:
            try:
                pid,_=os.waitpid(-1,os.WNOHANG)
                if not pid:break
            except ChildProcessError:break
    assert hashlib.sha256((source/'global/pg_control').read_bytes()).hexdigest()==source_hash
    result.update(passed=True,original_native_state_preserved=True,old_fixture_unchanged=True,
                  positive_sealed_finish_accepted=False,source_kernel='driver-kernel-r4',new_kernel='driver-kernel-r5')
finally:
    if connection is not None:connection.close()
    if started or processes()['postgres']:
        r=command([prefix/'bin/pg_ctl','-D',data,'-w','-t','30','-m','fast','stop'],'cleanup-stop',False)
        if r.returncode:command([prefix/'bin/pg_ctl','-D',data,'-w','-t','15','-m','immediate','stop'],'cleanup-immediate',False)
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
