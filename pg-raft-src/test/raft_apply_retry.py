#!/usr/bin/env python3
"""Real control apply failure > old 60s deadline, then successful retry.

This deliberately changes only disposable node 2; keep nodes 1/3 stopped.
It does not test transactional crash atomicity or a business data shard.
"""
import os
from pathlib import Path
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
    raise SystemExit('Refusing: disposable fixture required.')
for n in (1, 3):
    if subprocess.run(['/work/pg-install/bin/pg_ctl', '-D', str(root / f'node{n}'), 'status'],
                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
        raise SystemExit('Refusing: nodes 1 and 3 must be stopped.')
c = psycopg2.connect(host='127.0.0.1', port=18533, dbname='postgres', user='postgres', connect_timeout=5)
c.autocommit = True

def q(sql, args=()):
    with c.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall() if cur.description else []

def state():
    return q('SELECT current_term,last_log_index,commit_index,last_applied,base_index,base_term '
             'FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]

created = False
try:
    q('SET statement_timeout=5000')
    before = state()
    term, last, commit, applied, base, baseterm = before
    assert last == commit == applied, before
    prevterm = baseterm if last == base else q('SELECT term FROM partdist.raft_log WHERE group_id=0 AND log_index=%s', (last,))[0][0]
    q("CREATE FUNCTION public.raft_test_apply_fail() RETURNS trigger LANGUAGE plpgsql AS $$"
      "BEGIN IF NEW.node_id=3 THEN RAISE EXCEPTION 'injected transient metadata apply failure'; END IF; RETURN NEW; END $$")
    created = True
    q('CREATE TRIGGER raft_test_apply_fail BEFORE INSERT OR UPDATE ON partdist.node_map '
      'FOR EACH ROW EXECUTE FUNCTION public.raft_test_apply_fail()')
    result = q("SELECT partdist.pg_raft_append_entries(%s,3,%s,%s,%s,%s,%s,'OP_NODE_STATUS',"
               "'{\"node_id\":3,\"status\":\"active\"}',0,NULL)",
               (term+100, last, prevterm, last+1, last+1, term+100))[0][0]
    assert result.endswith(' 1'), result
    assert state()[1:4] == (last+1, last+1, applied)
    print(f'Injected metadata apply error: last={last+1}, commit={last+1}, applied={applied}.', flush=True)
    deadline = time.monotonic() + 63
    while time.monotonic() < deadline:
        time.sleep(min(5, max(0, deadline-time.monotonic())))
        q('SELECT partdist.pg_raft_apply_committed()')
        assert state()[3] == applied, 'failed command was silently skipped'
    print('PASS: repeated application failures never advance the cursor beyond the old 60-second deadline.', flush=True)
    q('DROP TRIGGER raft_test_apply_fail ON partdist.node_map')
    q('DROP FUNCTION public.raft_test_apply_fail()')
    created = False
    q('SELECT partdist.pg_raft_apply_committed()')
    assert state()[3] == last+1
    assert q('SELECT status FROM partdist.node_map WHERE node_id=3')[0][0] == 'active'
    print('PASS: removing the injected failure replays the same committed command and advances application.', flush=True)
finally:
    if created:
        q('DROP TRIGGER IF EXISTS raft_test_apply_fail ON partdist.node_map')
        q('DROP FUNCTION public.raft_test_apply_fail()')
    c.close()
