"""Native regression and negative control for the prepared finish guard.

Only the dedicated disposable container, a new relocated runtime and new
PGDATA are used. The default verifies refusal with the repaired guard;
unsafe-old reproduces the previous bypass. Neither is successful business/
VACU acceptance. No Raft group, decision or identity is fabricated.
"""
import argparse
import ctypes
import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import shutil
import socket
import subprocess
import time

import psycopg2

from test_native_driver_seal import _frame

assert socket.gethostname()=='118ac2a4668c'
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert ctypes.CDLL(None).prctl(36,1,0,0,0)==0
parser=argparse.ArgumentParser()
parser.add_argument('--run',required=True)
parser.add_argument('--expect',choices=['reject','unsafe-old'],default='reject')
args=parser.parse_args()
assert re.fullmatch(r'driver-guard-(fixed|negative)-r[0-9]+',args.run)
base=Path('/work/scale-e2e-v8/normal-current-afa936b')
root=base/args.run;assert not root.exists();root.mkdir()
runtime=root/'runtime';data=root/'data';started=False;connection=None
old=base/'driver-replay-r9/source/pg-partdist-src'
new=base/'driver-replay-r10/source/pg-partdist-src'
changed=[]
for file in new.rglob('*'):
    if file.is_file() and (file.suffix in ('.c','.h') or file.name=='Makefile'):
        relative=file.relative_to(new)
        if file.read_bytes()!=(old/relative).read_bytes(): changed.append(str(relative))
assert changed==['src/dtx/dtx_participant.c'],changed
selected=old if args.expect=='unsafe-old' else new
result={'scope':'Native prepared finish-guard regression/negative control in a new isolated runtime. No normal business/consensus acceptance.',
        'expect':args.expect,
        'safety_passed':False,'expected_unsafe_behavior_reproduced':False,'commands':[],'queries':[],
        'only_changed_compilation_input':changed,'old_guard_sha256':hashlib.sha256((old/changed[0]).read_bytes()).hexdigest(),
        'old_library_sha256':hashlib.sha256((old/'pg_partdist.so').read_bytes()).hexdigest()}


def save(): (root/'result.json').write_text(json.dumps(result,indent=2))


def processes():
    found={'postgres':[],'zombies':[]}
    for p in Path('/proc').glob('[0-9]*/status'):
        try: text=p.read_text();comm=(p.parent/'comm').read_text().strip()
        except FileNotFoundError: continue
        if comm=='postgres': found['postgres'].append(int(p.parent.name))
        if 'State:\tZ' in text: found['zombies'].append(int(p.parent.name))
    return found


def run(command,name,user=False,check=True):
    command=list(map(str,command))
    if user: command=['runuser','-u','postgres','--']+command
    reply=subprocess.run(command,capture_output=True,text=True,timeout=45)
    (root/(name+'.stdout')).write_text(reply.stdout);(root/(name+'.stderr')).write_text(reply.stderr)
    result['commands'].append({'name':name,'command':command,'code':reply.returncode});save()
    if check: assert reply.returncode==0,(name,reply.stderr)
    return reply


def query(statement,parameters=None,reject=None):
    record={'sql':statement,'parameters':parameters};result['queries'].append(record)
    try:
        with connection.cursor() as cursor:
            cursor.execute(statement,parameters)
            rows=cursor.fetchall() if cursor.description else None
            record['rows']=rows;save();assert reject is None
            return rows
    except psycopg2.Error as error:
        record.update(error=str(error),sqlstate=error.pgcode);save()
        if reject:
            assert error.pgcode==reject,(error.pgcode,reject,str(error))
            assert 'native prepared branch lacks a verified durable terminal verdict' in str(error)
            return None
        raise


assert not any(processes().values()),processes()
try:
    shutil.copytree(base/'driver-kernel-r3/install',runtime)
    shutil.copy2(selected/'pg_partdist.so',runtime/'lib/postgresql/pg_partdist.so')
    helper=base/'driver-replay-r10/native-observer.so';assert helper.exists()
    result['runtime_library_sha256']=hashlib.sha256((runtime/'lib/postgresql/pg_partdist.so').read_bytes()).hexdigest()
    assert result['runtime_library_sha256']==hashlib.sha256((selected/'pg_partdist.so').read_bytes()).hexdigest()
    account=pwd.getpwnam('postgres');data.mkdir();os.chown(data,account.pw_uid,account.pw_gid)
    log=root/'server.log';log.touch();os.chown(log,account.pw_uid,account.pw_gid)
    run([runtime/'bin/initdb','-D',data,'-A','trust','--locale=C','--no-instructions'],'initdb',True)
    with (data/'postgresql.conf').open('a') as settings:
        settings.write("\nport=19424\nlisten_addresses='127.0.0.1'\nshared_preload_libraries='citus'\nfsync=on\nmax_prepared_transactions=32\n")
    run([runtime/'bin/pg_ctl','-D',data,'-l',log,'-w','-t','30','start'],'start',True);started=True
    connection=psycopg2.connect(host='127.0.0.1',port=19424,user='postgres',dbname='postgres');connection.autocommit=True
    assert query("SELECT current_setting('data_directory')")==[(str(data),)]
    query('CREATE EXTENSION citus; CREATE EXTENSION pg_partdist; CREATE EXTENSION pg_raft')
    query("CREATE FUNCTION public.record_driver_frame(bytea,integer,integer) RETURNS void LANGUAGE C STRICT AS '%s','test_native_driver_record'"%helper)
    query('CREATE TABLE public.undecided_native_rows(id integer)')
    sid=int(query('SELECT system_identifier::text FROM pg_control_system()')[0][0]);database=query('SELECT oid::integer FROM pg_database WHERE datname=current_database()')[0][0]
    gid='shardpg_fc_81_11_1';frame=_frame(sid,database)
    query("BEGIN; SELECT public.record_driver_frame(decode(%s,'hex'),1,2); INSERT INTO public.undecided_native_rows VALUES(1); PREPARE TRANSACTION %s",(frame.hex(),gid))
    assert query('SELECT count(*) FROM public.undecided_native_rows')==[(0,)]
    connection.close();connection=None
    run([runtime/'bin/pg_ctl','-D',data,'-w','-t','30','-m','fast','stop'],'stop-before-preload',True);started=False
    with (data/'postgresql.conf').open('a') as settings:
        settings.write("\nshared_preload_libraries='citus,pg_partdist'\npg_partdist.dtx_2pc_enabled=off\n")
    run([runtime/'bin/pg_ctl','-D',data,'-l',log,'-w','-t','30','start'],'start-old-real-guard',True);started=True
    connection=psycopg2.connect(host='127.0.0.1',port=19424,user='postgres',dbname='postgres');connection.autocommit=True
    assert query('SHOW pg_partdist.dtx_2pc_enabled')==[('off',)]
    assert query('SELECT count(*) FROM partdist.dtx_driver_state')==[(0,)]
    assert query('SELECT count(*) FROM partdist.dtx_outcome')==[(0,)]
    if args.expect=='unsafe-old':
        query('COMMIT PREPARED %s',(gid,))
        assert query('SELECT count(*) FROM public.undecided_native_rows')==[(1,)]
        assert query('SELECT count(*) FROM pg_prepared_xacts')==[(0,)]
        result['expected_unsafe_behavior_reproduced']=True
    else:
        query('COMMIT PREPARED %s',(gid,),reject='55000')
        query('ROLLBACK PREPARED %s',(gid,),reject='55000')
        assert query('SELECT count(*) FROM public.undecided_native_rows')==[(0,)]
        assert query('SELECT count(*) FROM pg_prepared_xacts')==[(1,)]
        result['preserved_undecided_native_fixture']=gid
        result['safety_passed']=True
finally:
    if connection is not None: connection.close()
    if started or processes()['postgres']:
        stopped=run([runtime/'bin/pg_ctl','-D',data,'-w','-t','30','-m','fast','stop'],'stop-final',True,False)
        if stopped.returncode:
            run([runtime/'bin/pg_ctl','-D',data,'-w','-t','15','-m','immediate','stop'],'stop-immediate',True,False)
    for _ in range(100):
        while True:
            try:
                pid,_=os.waitpid(-1,os.WNOHANG)
                if not pid: break
            except ChildProcessError: break
        if not any(processes().values()): break
        time.sleep(.05)
    result['cleanup']=processes();save();assert not any(result['cleanup'].values()),result['cleanup']
    print(json.dumps({'expected_unsafe_behavior_reproduced':result['expected_unsafe_behavior_reproduced'],'safety_passed':result['safety_passed'],'cleanup':result['cleanup']}))
