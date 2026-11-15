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
out=root/'evidence/raft-witness-corruption-r578'
port=19101
assert os.geteuid()!=0 and Path('/.dockerenv').exists() and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/raft-node-mismatch-r577/result.json').read_text())['passed'] is True
assert not out.exists() and not (data/'postmaster.pid').exists()
assert data.resolve().is_relative_to(work.resolve()) and not data.is_symlink()
files=[data/'pg_raft_seen']
for p in files:
    assert p.is_file() and not p.is_symlink() and not (p.parent/(p.name+'.r578-backup')).exists()
with socket.socket() as probe:
    probe.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
    probe.bind(('127.0.0.1',port))
out.mkdir()
result={'scope':__doc__,'started':time.time(),'passed':False,'steps':[],'moved':[]}
started=False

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
    p=subprocess.run(args,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,timeout=150)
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
    result['scope']='Control-group witness corruption on an initialized single voter; original witness inode is preserved and restored. No power-loss or multi-node claim.'
    result['original_files']={p.name:{'sha256':sha(p),'inode':p.stat().st_ino} for p in files}
    result['rdl_before']=sha(data/'pg_raft_durable_log.0')
    for p in files:
        p.rename(p.parent/(p.name+'.r578-backup'));result['moved'].append(p.name);save()
    backup=files[0].parent/(files[0].name+'.r578-backup')
    damaged=bytearray(backup.read_bytes()); assert len(damaged)>0
    damaged[0] ^= 0x5a
    with files[0].open('xb') as f:
        f.write(damaged); f.flush(); os.fsync(f.fileno())
    result['corrupt_witness_sha256']=sha(files[0]);save()
    ctl('start')
    samples=[];deadline=time.monotonic()+30
    while time.monotonic()<deadline:
        rows=query('SELECT state,current_term,leader_node_id,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')
        samples.append(rows);result['samples']=samples;save()
        if rows and rows[0][0] in ('leader','candidate'):
            raise AssertionError('historical group participated in election with corrupt witness')
        time.sleep(2)
    result['proposal']=query("SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")
    assert result['proposal']==[(0,)]
    ctl('stop')
    result['rdl_after_missing']=sha(data/'pg_raft_durable_log.0')
    assert result['rdl_after_missing']==result['rdl_before']
    result['fault_phase_passed']=True
except BaseException as exc:
    result['error']=repr(exc);result['traceback']=traceback.format_exc()
finally:
    try:
        if started and (data/'postmaster.pid').exists():ctl('stop')
        for p in files:
            backup=p.parent/(p.name+'.r578-backup')
            if backup.exists():
                if p.exists():
                    produced=out/(p.name+'.during-fault');assert not produced.exists();p.rename(produced)
                backup.rename(p)
                assert p.stat().st_ino==result['original_files'][p.name]['inode'] and sha(p)==result['original_files'][p.name]['sha256']
        result['originals_restored']=True;save()
        ctl('start')
        deadline=time.monotonic()+180
        while True:
            rows=query('SELECT state,current_term,leader_node_id,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')
            if rows and rows[0][0]=='leader':break
            if time.monotonic()>=deadline:raise RuntimeError('original state did not elect leader after restore: '+repr(rows))
            time.sleep(1)
        result['restored_status']=rows
        ctl('stop')
        result['passed']=bool(result.get('fault_phase_passed'))
    except BaseException as exc:
        result['restore_error']=repr(exc);result['passed']=False
        if started and (data/'postmaster.pid').exists():
            try:ctl('stop')
            except BaseException as stop_exc:result['stop_error']=repr(stop_exc)
    result['finished']=time.time();save()
print(json.dumps({'passed':result['passed'],'evidence':str(out),'error':result.get('error'),'restore_error':result.get('restore_error')}))
if not result['passed']:raise SystemExit(1)
