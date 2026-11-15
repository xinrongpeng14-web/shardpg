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
out=root/'evidence/raft-node-mismatch-r577'
port=19101
assert os.geteuid()!=0 and Path('/.dockerenv').exists() and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/raft-hardstate-witness-loss-r576/result.json').read_text())['passed'] is True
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

def save():
    temp=out/'result.tmp'; temp.write_text(json.dumps(result,indent=2,ensure_ascii=False,default=str)); os.replace(temp,out/'result.json')
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def ctl(action,mode='fast',wrong_id=False):
    global started
    args=[str(runtime/'bin/pg_ctl'),'-D',str(data)]
    if action=='start':
        assert not (data/'postmaster.pid').exists()
        started=True
        if wrong_id: args+=['-o','-c pg_raft.node_id=2']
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
    result['scope']='Configured node number 2 is attempted against a previously initialized node-1 identity. A single control voter only; no cloning or power loss.'
    tracked=[data/'pg_raft_node_identity',data/'pg_raft_node_identity.guard',data/'pg_raft_hardstate',data/'pg_raft_seen',data/'pg_raft_durable_log.0']
    result['before']={p.name:sha(p) for p in tracked};save()
    try:
        ctl('start',wrong_id=True)
    except RuntimeError as exc:
        result['wrong_start_error']=repr(exc)
        log=(out/'server.log').read_text()
        assert 'identity' in log.lower() or 'node_id' in log.lower(), 'startup failed for a reason unrelated to identity'
        result['wrong_identity_rejected_at_start']=True
        if (data/'postmaster.pid').exists():ctl('stop')
    else:
        result['reported_node_id']=query("SELECT current_setting('pg_raft.node_id')")
        assert result['reported_node_id']==[('2',)]
        samples=[];deadline=time.monotonic()+30
        while time.monotonic()<deadline:
            rows=query('SELECT state,current_term,leader_node_id FROM partdist.pg_raft_group_status() WHERE group_id=0')
            samples.append(rows);result['samples']=samples;save()
            if rows and rows[0][0] in ('leader','candidate'):
                raise AssertionError('mismatched node identity participated in election')
            time.sleep(2)
        result['proposal']=query("SELECT partdist.pg_raft_group_propose(0,'OP_NOOP','{}')")
        assert result['proposal']==[(0,)]
        ctl('stop')
    result['after_wrong_id']={p.name:sha(p) for p in tracked}
    assert result['before']==result['after_wrong_id'], 'identity mismatch mutated existing Raft state'
    result['fault_phase_passed']=True
except BaseException as exc:
    result['error']=repr(exc);result['traceback']=traceback.format_exc()
finally:
    try:
        if started and (data/'postmaster.pid').exists():ctl('stop')
        ctl('start')
        deadline=time.monotonic()+180
        while True:
            rows=query('SELECT state,current_term,leader_node_id,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')
            if rows and rows[0][0]=='leader':break
            if time.monotonic()>=deadline:raise RuntimeError('original identity did not recover: '+repr(rows))
            time.sleep(1)
        result['restored_status']=rows;ctl('stop');result['passed']=bool(result.get('fault_phase_passed'))
    except BaseException as exc:
        result['restore_error']=repr(exc);result['passed']=False
        if started and (data/'postmaster.pid').exists():
            try:ctl('stop')
            except BaseException as stop_exc:result['stop_error']=repr(stop_exc)
    result['finished']=time.time();save()
print(json.dumps({'passed':result['passed'],'evidence':str(out),'error':result.get('error'),'restore_error':result.get('restore_error')}))
if not result['passed']:raise SystemExit(1)
