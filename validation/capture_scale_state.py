#!/usr/bin/env python3
"""Write a read-only state snapshot of our marked disposable scale fixture."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from datetime import datetime, timezone

import psycopg2

fixture = os.environ.get('SHARDPG_TEST_FIXTURE', 'v4')
label = sys.argv[1] if len(sys.argv) == 2 else ''
if not re.fullmatch(r'v[0-9]{1,3}', fixture) or not re.fullmatch(r'[a-z0-9_-]{1,48}', label):
    raise SystemExit('Invalid fixture or evidence label')
root = Path('/work') / f'scale-e2e-{fixture}'
port_base = 18731 if fixture == 'v8' else 18631
marker = root / 'DISPOSABLE-SCALE-FIXTURE'
if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or
        not Path('/.dockerenv').exists() or
        os.uname().nodename != os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') or
        not marker.is_file() or marker.is_symlink() or
        marker.read_text().strip() != 'SHARDPG DISPOSABLE SCALE TEST ONLY'):
    raise SystemExit('Refusing unmarked or non-isolated fixture')

queries = {
    'identity': "SELECT partdist.pg_raft_cluster_uuid(),partdist.pg_raft_bootstrap_voters()",
    'node_map': 'SELECT to_jsonb(m) FROM partdist.node_map m ORDER BY node_id',
    'citus_nodes': 'SELECT to_jsonb(n) FROM pg_dist_node n ORDER BY nodeid',
    'citus_shards': 'SELECT to_jsonb(s) FROM pg_dist_shard s ORDER BY shardid',
    'placements': 'SELECT to_jsonb(p) FROM pg_dist_placement p ORDER BY shardid',
    'raft_groups': 'SELECT to_jsonb(g) FROM partdist.raft_group g ORDER BY group_id',
    'raft_status': 'SELECT group_id,state,current_term,leader_node_id,commit_index,last_applied '
                   'FROM partdist.pg_raft_group_status() ORDER BY group_id',
    'raft_log': 'SELECT group_id,log_index,term,op_type,committed '
                'FROM partdist.raft_log ORDER BY group_id,log_index',
    'group_genesis': 'SELECT to_jsonb(g) FROM partdist.raft_group_genesis g ORDER BY group_id',
    'partition_map': 'SELECT to_jsonb(p) FROM partdist.partition_map p ORDER BY partition_id',
    'prepared': 'SELECT gid,owner,database FROM pg_prepared_xacts ORDER BY gid',
}

state = {'fixture': str(root), 'label': label,
         'captured_at_utc': datetime.now(timezone.utc).isoformat(), 'nodes': {}}
for node in (1, 2, 3, 47):
    pgdata = root / f'node{node}'
    if not pgdata.is_dir():
        continue
    info = {'server_log': str(pgdata / 'server.log')}
    ctl = subprocess.run(['/work/pg-install/bin/pg_ctl', '-D', str(pgdata), 'status'],
                         text=True, capture_output=True)
    info['pg_ctl'] = {'code': ctl.returncode, 'output': (ctl.stdout + ctl.stderr).strip()}
    info['files'] = {}
    for path in sorted(pgdata.glob('pg_raft_*')):
        if path.is_file() and not path.is_symlink():
            raw = path.read_bytes()
            info['files'][path.name] = {'size': len(raw),
                                        'sha256': hashlib.sha256(raw).hexdigest()}
    if ctl.returncode == 0:
        try:
            conn = psycopg2.connect(host='127.0.0.1', port=port_base + node,
                                    dbname='postgres', user='postgres', connect_timeout=5)
            conn.autocommit = True
            info['queries'] = {}
            for name, sql in queries.items():
                try:
                    with conn.cursor() as cur:
                        cur.execute(sql)
                        info['queries'][name] = cur.fetchall()
                except Exception as exc:
                    info['queries'][name] = {'error': str(exc)}
            conn.close()
        except Exception as exc:
            info['connect_error'] = str(exc)
    state['nodes'][str(node)] = info

dest = root / 'evidence'
dest.mkdir(mode=0o700, exist_ok=True)
out = dest / f'{label}.json'
with out.open('x') as f:
    json.dump(state, f, indent=2, default=str, sort_keys=True)
print(out)
