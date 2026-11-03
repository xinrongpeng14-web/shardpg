#!/usr/bin/env python3
"""Committed-prefix and same-term identity checks in the disposable fixture."""
import os
from pathlib import Path
import subprocess
import psycopg2

root = Path('/work/fault-test')
marker = root / 'DISPOSABLE-RAFT-FIXTURE'
if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or not Path('/.dockerenv').exists() or
        os.uname().nodename != os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') or
        not marker.is_file() or marker.is_symlink() or
        marker.read_text().strip() != 'SHARDPG DISPOSABLE FAULT TEST ONLY' or
        (root / 'active').exists()):
    raise SystemExit('Refusing: dedicated disposable fixture required.')
for node in (1, 3):
    if subprocess.run(['/work/pg-install/bin/pg_ctl', '-D', str(root / f'node{node}'), 'status'],
                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
        raise SystemExit('Refusing: fixture nodes 1 and 3 must be stopped.')
gid = int(os.environ.get('FAULT_GROUP', '1960200'))
if not 1 <= gid < 9999999999999:
    raise SystemExit('Invalid fresh FAULT_GROUP.')
if (root / 'node2' / f'pg_raft_hardstate.{gid}').exists():
    raise SystemExit('Refusing existing group.')
c = psycopg2.connect(host='127.0.0.1', port=18533, dbname='postgres', user='postgres', connect_timeout=5)
c.autocommit = True

def q(sql, args=()):
    with c.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall() if cur.description else []

def append(term, index, entryterm, payload='{}', op='OP_TEST', commit=0, prev=None, prevterm=None):
    if prev is None: prev = index - 1
    if prevterm is None: prevterm = 0 if prev == 0 else (100 if prev == 1 else 101)
    return q('SELECT partdist.pg_raft_append_entries(%s,3,%s,%s,%s,%s,%s,%s,%s,%s,NULL)',
             (term,prev,prevterm,commit,index,entryterm,op,payload,gid))[0][0]

def state():
    return q('SELECT last_log_index,commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id=%s',(gid,))[0]

def rows():
    return q('SELECT log_index,term,op_type,payload::text FROM partdist.raft_log WHERE group_id=%s ORDER BY log_index',(gid,))

try:
    q('SET statement_timeout=5000')
    assert q('SELECT partdist.pg_raft_group_create_internal(%s,ARRAY[2,3])',(gid,))[0][0]
    q('SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=%s',(gid,))
    assert append(100,1,100,'{"key":"a b"}',commit=1) == '100 1'
    before, old = state(), rows()
    assert before[:2] == (1,1)
    assert append(101,1,101,'{"key":"replacement"}',commit=1) == '101 0'
    assert state() == before and rows() == old
    print('PASS: different-term conflict cannot truncate committed/applied history.', flush=True)
    assert append(101,1,100,'{"key":"ab"}') == '101 0'
    assert append(101,1,100,'{"key":"a b"}',op='OP_OTHER') == '101 0'
    assert rows() == old and state() == before
    assert append(101,1,100,'{ "key" : "a b" }') == '101 1'
    print('PASS: same-term different content/op rejected; equivalent JSON retransmission accepted.', flush=True)
    assert append(101,2,101,commit=2) == '101 1'
    assert append(101,3,101,'{"tail":1}',commit=2) == '101 1'
    assert append(102,3,102,'{"tail":2}',commit=2) == '102 1'
    assert rows()[-1][1] == 102 and state()[:2] == (3,2)
    print('PASS: higher-term replacement of an uncommitted tail remains usable.', flush=True)
    before, old = state(), rows()
    assert append(103,4,103,prev=0,prevterm=0) == '102 0'
    assert state() == before and rows() == old
    print('PASS: a message cannot append beyond the prefix it proves.', flush=True)
    for payload, op in [('{}', 'x'*128), ('{"large":"'+'x'*10000+'"}', 'OP_TEST')]:
        assert append(103,3,103,payload,op=op) == '102 0'
        assert state() == before and rows() == old
    assert append(103,0,0,payload=None,op='OP_TEST',prev=0,prevterm=0) == '102 0'
    assert state() == before and rows() == old
    print('PASS: oversized or incomplete commands cannot truncate a tail or change term.', flush=True)
    current, commit = q('SELECT current_term,commit_index FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
    assert commit > 0, 'control group needs real committed history from control_quorum_smoke.sh'
    nodes = q('SELECT node_id,hostname,port,status FROM partdist.node_map ORDER BY node_id')
    progress = q('SELECT last_log_index,commit_index,last_applied,base_index FROM partdist.pg_raft_group_status() WHERE group_id=0')
    response = q("SELECT partdist.pg_raft_install_snapshot(%s,3,%s,1,'[]','[]')",(current+100,commit))[0][0]
    assert response.endswith(' 1')
    assert q('SELECT node_id,hostname,port,status FROM partdist.node_map ORDER BY node_id') == nodes
    assert q('SELECT last_log_index,commit_index,last_applied,base_index FROM partdist.pg_raft_group_status() WHERE group_id=0') == progress
    print('PASS: stale snapshot does not overwrite committed metadata or rewind progress.', flush=True)
finally:
    c.close()
