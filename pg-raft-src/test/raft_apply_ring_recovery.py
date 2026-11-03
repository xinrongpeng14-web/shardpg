#!/usr/bin/env python3
"""Read/apply real committed descriptors older than the 128-entry ring.

The fixture intentionally rewinds ONLY its v3 applied cursor while stopped.
This is a synthetic recovery input, not a real crash/durability proof.
"""
import json
import os
from pathlib import Path
import struct
import subprocess
import time
import psycopg2

root = Path('/work/fault-test')
marker = root / 'DISPOSABLE-RAFT-FIXTURE'
if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or not Path('/.dockerenv').exists() or
        os.uname().nodename != os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') or
        not marker.is_file() or marker.is_symlink() or
        marker.read_text().strip() != 'SHARDPG DISPOSABLE FAULT TEST ONLY' or
        (root / 'active').exists()):
    raise SystemExit('Refusing: dedicated disposable fixture required.')
pg = '/work/pg-install/bin/pg_ctl'
data = root / 'node2'
for n in (1, 2, 3):
    if subprocess.run([pg, '-D', str(root / f'node{n}'), 'status'],
                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
        raise SystemExit('Refusing: all nodes must initially be stopped.')
evidence = root / 'ring-recovery'
evidence.mkdir(exist_ok=False)
c = None
active = False

def start():
    global c, active
    subprocess.run([pg, '-D', str(data), '-l', str(data/'server.log'), '-w', 'start'], check=True)
    active = True
    c = psycopg2.connect(host='127.0.0.1', port=18533, dbname='postgres', user='postgres', connect_timeout=5)
    c.autocommit = True

def stop():
    global active
    if c: c.close()
    if active:
        subprocess.run([pg, '-D', str(data), '-m', 'fast', '-w', 'stop'], check=True)
        active = False

def q(sql, args=()):
    with c.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall() if cur.description else []

try:
    start()
    q('SET statement_timeout=10000')
    term, last, commit, applied, base, baseterm = q('SELECT current_term,last_log_index,commit_index,last_applied,base_index,base_term '
                                                   'FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
    assert last == commit == applied
    threshold = int(q("SHOW pg_raft.compact_threshold")[0][0])
    assert threshold == 0 or last+160-base < threshold, 'fixture would compact this test range'
    prevterm = baseterm if last == base else q('SELECT term FROM partdist.raft_log WHERE group_id=0 AND log_index=%s',(last,))[0][0]
    q('CREATE TABLE public.raft_test_apply_audit(seq bigint GENERATED ALWAYS AS IDENTITY, name text)')
    q("CREATE FUNCTION public.raft_test_apply_audit() RETURNS trigger LANGUAGE plpgsql AS $$"
      "BEGIN IF NEW.node_id=3 THEN INSERT INTO public.raft_test_apply_audit(name) VALUES(NEW.hostname); END IF; RETURN NEW; END $$")
    q('CREATE TRIGGER raft_test_apply_audit AFTER INSERT OR UPDATE ON partdist.node_map '
      'FOR EACH ROW EXECUTE FUNCTION public.raft_test_apply_audit()')
    term += 100
    names = [f'ring-replay-{i}' for i in range(160)]
    for offset, name in enumerate(names, 1):
        index = last+offset
        response = q("SELECT partdist.pg_raft_append_entries(%s,3,%s,%s,%s,%s,%s,'OP_NODE_STATUS',%s,0,NULL)",
                     (term,index-1,prevterm,index,index,term,json.dumps({'node_id':3,'status':'active','hostname':name})))[0][0]
        assert response == f'{term} 1', (index,response)
        prevterm = term
    assert q('SELECT last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0')[0][0] == last+160
    q('TRUNCATE public.raft_test_apply_audit')
    stop()
    hs = data / 'pg_raft_hardstate'
    raw = hs.read_bytes()
    assert len(raw)==56 and struct.unpack_from('=II',raw)==(0x52484654,3)
    (evidence/'original-hardstate').write_bytes(raw)
    modified = bytearray(raw)
    struct.pack_into('=q',modified,32,applied)
    temp = data/'ring-test-hardstate-next'
    with temp.open('xb') as f:
        f.write(modified); f.flush(); os.fsync(f.fileno())
    temp.replace(hs)
    fd=os.open(data,os.O_DIRECTORY)
    try: os.fsync(fd)
    finally: os.close(fd)
    start()
    deadline = time.monotonic()+30
    while time.monotonic()<deadline:
        q('SELECT partdist.pg_raft_apply_committed()')
        if q('SELECT last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0')[0][0]==last+160:
            break
        time.sleep(0.2)
    observed = [row[0] for row in q('SELECT name FROM public.raft_test_apply_audit ORDER BY seq')]
    (evidence/'applied-sequence.json').write_text(json.dumps(observed))
    assert observed == names, (len(observed),observed[:3],observed[-3:])
    print('PASS: all 160 commands replayed in order after synthetic cursor rewind; entries outside the ring were read and applied, never skipped.',flush=True)
    q('DROP TRIGGER raft_test_apply_audit ON partdist.node_map')
    q('DROP FUNCTION public.raft_test_apply_audit()')
    q('DROP TABLE public.raft_test_apply_audit')
finally:
    stop()
