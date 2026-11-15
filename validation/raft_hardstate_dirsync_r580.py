"""Remove both control hardstate and witness from one disposable initialized node.

Uses the exact stopped r566 fixture. Its original files are renamed, retained,
and restored; any files produced during the fault are preserved as evidence.
This is process restart and targeted file-loss testing, not whole-PGDATA rollback,
cloning, multiple voters, data-group recovery, or physical power-loss testing.
"""
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import time
import traceback
import psycopg2

root=Path('/work/scale-e2e-v8')
work=root/'self-genesis-live-r566'
data=work/'data'
runtime=root/'runtime-self-genesis-r554'
out=root/'evidence/raft-hardstate-dirsync-r580'
port=19101
assert os.geteuid()!=0 and Path('/.dockerenv').exists() and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/raft-witness-corruption-r578/result.json').read_text())['passed'] is True
assert not out.exists() and not (data/'postmaster.pid').exists()
assert data.resolve().is_relative_to(work.resolve()) and not data.is_symlink()
files=[data/'pg_raft_hardstate',data/'pg_raft_seen']
for p in files:
    assert p.is_file() and not p.is_symlink() and not (p.parent/(p.name+'.r576-backup')).exists()
with socket.socket() as probe:
    probe.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
    probe.bind(('127.0.0.1',port))
out.mkdir()
result={'scope':__doc__,'started':time.time(),'passed':False,'steps':[],'moved':[]}
started=False
inject=False

def save():
    temp=out/'result.tmp'; temp.write_text(json.dumps(result,indent=2,ensure_ascii=False,default=str)); os.replace(temp,out/'result.json')
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def ctl(action,mode='fast'):
    global started
    args=[str(runtime/'bin/pg_ctl'),'-D',str(data)]
    if action=='start':
        assert not (data/'postmaster.pid').exists()
        started=True
        args+=['-l',str(out/'server.log'),'-w','-t','120','start']
    else:
        lines=(data/'postmaster.pid').read_text().splitlines(); assert lines[1]==str(data) and int(lines[3])==port
        pid=int(lines[0]); assert str(data).encode() in Path('/proc/%d/cmdline'%pid).read_bytes().split(b'\0')
        args+=['-m',mode,'-w','-t','120','stop']
    step={'action':action,'command':args,'at':time.time()};result['steps'].append(step);save()
    process_env=dict(os.environ)
    if action=='start' and inject:
        process_env.update({'LD_PRELOAD':str(out/'fault.so'), 'SHARDPG_TEST_ISOLATED':'1',
            'SHARDPG_FAULT_TARGET':str(data/'pg_raft_hardstate'), 'SHARDPG_FAULT_TRIGGER':str(out/'trigger'),
            'SHARDPG_FAULT_HIT':str(out/'hit'), 'SHARDPG_FAULT_MODE':'dir_fsync'})
    p=subprocess.run(args,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,timeout=150,env=process_env)
    (out/('%02d-%s.log'%(len(result['steps']),action))).write_text(p.stdout)
    step['returncode']=p.returncode;save()
    if p.returncode:raise RuntimeError('pg_ctl '+action+' failed')
    if action=='stop':started=False
def query(statement):
    c=psycopg2.connect(host=str(work/'socket'),port=port,user='postgres',dbname='postgres',connect_timeout=20)
    c.autocommit=True
    try:
        with c.cursor() as q:
            q.execute('SET statement_timeout=30000');q.execute(statement);return q.fetchall()
    finally:c.close()
try:
    result['scope']='One real control voter: hardstate rename succeeds but parent-directory fsync is faulted on election; then restart with injection removed. Simulated I/O error, not real power loss.'
    save()
    build=subprocess.run(['cc','-shared','-fPIC','-Wall','-Wextra','-Werror','-o',str(out/'fault.so'),'/source/pg-raft-src/test/hardstate_fault_inject.c','-ldl'],text=True,capture_output=True)
    (out/'injector-build.log').write_text(build.stdout+build.stderr)
    assert build.returncode==0
    result['before']={p.name:sha(p) for p in (data/'pg_raft_hardstate',data/'pg_raft_seen',data/'pg_raft_durable_log.0')}
    (out/'trigger').touch(exist_ok=False);inject=True;ctl('start')
    deadline=time.monotonic()+150;samples=[]
    while True:
        rows=query('SELECT state,current_term,leader_node_id,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')
        samples.append(rows);result['samples']=samples
        if (out/'hit').exists():
            result['hits']=(out/'hit').read_text();save()
            if rows and rows[0][0]=='hardstate_error':break
        if rows and rows[0][0]=='leader':raise AssertionError('leader elected while targeted hardstate directory sync is faulted')
        if time.monotonic()>=deadline:raise RuntimeError('directory fsync fault did not produce fenced state')
        save();time.sleep(2)
    assert any(line.startswith('dir_fsync pid=') for line in result['hits'].splitlines())
    result['proposal']=query("SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")
    assert result['proposal']==[(0,)]
    (out/'trigger').rename(out/'trigger.disabled');inject=False
    ctl('stop','immediate')
    result['rdl_after_fault']=sha(data/'pg_raft_durable_log.0')
    assert result['rdl_after_fault']==result['before']['pg_raft_durable_log.0']
    result['fault_phase_passed']=True;save()
    ctl('start')
    deadline=time.monotonic()+180
    while True:
        rows=query('SELECT state,current_term,leader_node_id,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')
        if rows and rows[0][0]=='leader':break
        if time.monotonic()>=deadline:raise RuntimeError('faulted hardstate did not recover: '+repr(rows))
        time.sleep(1)
    result['recovered_status']=rows
    result['post_restart_proposal']=query("SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")
    assert result['post_restart_proposal'][0][0]>0
    ctl('stop');result['passed']=True
except BaseException as exc:
    result['error']=repr(exc);result['traceback']=traceback.format_exc()
finally:
    trigger=out/'trigger'
    if trigger.exists():trigger.rename(out/'trigger.disabled')
    try:
        if started and (data/'postmaster.pid').exists():ctl('stop')
    except BaseException as exc:result['stop_error']=repr(exc);result['passed']=False
    result['finished']=time.time();save()
print(json.dumps({'passed':result['passed'],'evidence':str(out),'error':result.get('error')}))
if not result['passed']:raise SystemExit(1)
