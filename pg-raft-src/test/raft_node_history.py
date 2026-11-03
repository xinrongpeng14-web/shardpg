#!/usr/bin/env python3
"""Local history loss/identity/restart tests; one disposable node only."""
import os
from pathlib import Path
import subprocess
import re
import psycopg2

root = Path('/work/fault-test')
marker = root / 'DISPOSABLE-RAFT-FIXTURE'
if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or not Path('/.dockerenv').exists() or
        os.uname().nodename != os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') or
        not marker.is_file() or marker.is_symlink() or
        marker.read_text().strip() != 'SHARDPG DISPOSABLE FAULT TEST ONLY' or (root / 'active').exists()):
    raise SystemExit('Refusing: dedicated disposable fixture required.')
pg = Path('/work/pg-install/bin')
data = root / 'node2'
label = os.environ.get('HISTORY_CASE_LABEL', 'node-history-cases')
if not re.fullmatch(r'[a-z0-9-]+', label): raise SystemExit('Invalid evidence label.')
evidence = root / label
if evidence.exists(): raise SystemExit('Refusing to overwrite evidence.')
for n in (1,2,3):
    if subprocess.run([str(pg/'pg_ctl'),'-D',str(root/f'node{n}'),'status'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode == 0:
        raise SystemExit('Refusing: fixture nodes must initially be stopped.')
evidence.mkdir()
active = False
moved = []

def sync():
    fd = os.open(data,os.O_DIRECTORY)
    try: os.fsync(fd)
    finally: os.close(fd)

def start(node_id=None, fsync_off=False):
    global active
    args=[str(pg/'pg_ctl'),'-D',str(data),'-l',str(data/'server.log'),'-w','-t','30']
    if node_id is not None: args += ['-o',f'-c pg_raft.node_id={node_id}']
    if fsync_off: args += ['-o','-c fsync=off']
    subprocess.run(args+['start'],check=True)
    active=True

def stop():
    global active
    if active:
        subprocess.run([str(pg/'pg_ctl'),'-D',str(data),'-m','fast','-w','stop'],check=True)
        active=False

def q(sql,args=()):
    with psycopg2.connect(host='127.0.0.1',port=18533,dbname='postgres',user='postgres',connect_timeout=5) as c:
        with c.cursor() as cur:
            cur.execute(sql,args)
            return cur.fetchall()

def state():
    return q('SELECT state,current_term FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]

def hide(names,label):
    for name in names:
        src=data/name
        dest=evidence/(label+'-'+name)
        assert src.is_file() and not src.is_symlink()
        src.rename(dest)
        moved.append((src,dest))
    sync()

def restore():
    while moved:
        src,dest=moved.pop()
        assert not src.exists()
        dest.rename(src)
    sync()

try:
    start()
    initial=state()
    assert initial[0] not in ('hardstate_error','log_unavailable')
    hist=data/'pg_raft_seen_index.experimental'
    before=hist.read_bytes()
    assert q("SELECT partdist.pg_raft_rpc('RV 1000000 3 0 0 1960999')")[0][0] == '0 0'
    assert q('SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=1960999')[0][0] == 0
    assert hist.read_bytes() == before
    print('PASS: unknown network group does not allocate a slot or extend trusted history.',flush=True)
    stop()
    hardstate=(data/'pg_raft_hardstate').read_bytes()
    hide(['pg_raft_hardstate','pg_raft_seen'],'both')
    start()
    assert state()[0]=='hardstate_error'
    assert q("SELECT partdist.pg_raft_rpc('RV 1000000 3 0 0 0')")[0][0].endswith(' 0')
    assert not (data/'pg_raft_hardstate').exists() and not (data/'pg_raft_seen').exists()
    print('PASS: lost control hardstate and seen files are not recreated.',flush=True)
    stop(); restore()
    start()
    assert state()[0] not in ('hardstate_error','log_unavailable')
    stop()
    history_names=['pg_raft_seen_index.experimental','pg_raft_seen_index.lock.experimental','pg_raft_seen_anchor.experimental']
    hide(history_names,'history')
    start()
    assert state()[0]=='hardstate_error'
    assert all(not (data/n).exists() for n in history_names)
    assert (data/'pg_raft_hardstate').read_bytes()==hardstate
    print('PASS: missing node history is refused, not silently recreated.',flush=True)
    stop(); restore()
    start(33)
    assert state()[0]=='hardstate_error'
    assert (data/'pg_raft_hardstate').read_bytes()==hardstate
    print('PASS: changing node_id cannot adopt another local identity.',flush=True)
    stop()
    start(fsync_off=True)
    assert state()[0]=='hardstate_error'
    assert (data/'pg_raft_hardstate').read_bytes()==hardstate
    print('PASS: fsync=off cannot participate or alter saved hardstate.',flush=True)
    stop()
    start()
    assert state()[0] not in ('hardstate_error','log_unavailable')
    assert (data/'pg_raft_hardstate').read_bytes()==hardstate
    print('PASS: original identity and exact saved files restart normally.',flush=True)
finally:
    stop()
    restore()
