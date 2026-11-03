#!/usr/bin/env python3
"""Verify unsupported data-group onboarding fails before any Citus shard."""
import json
import os
from pathlib import Path

import psycopg2

root = Path('/work/scale-e2e-v5')
marker = root / 'DISPOSABLE-SCALE-FIXTURE'
if (os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or
        not Path('/.dockerenv').exists() or
        os.uname().nodename != os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME') or
        not marker.is_file() or marker.is_symlink() or
        marker.read_text().strip() != 'SHARDPG DISPOSABLE SCALE TEST ONLY'):
    raise SystemExit('Refusing unmarked or non-isolated fixture')
conn = psycopg2.connect(host='127.0.0.1', port=18632,
                        user='postgres', dbname='postgres', connect_timeout=5)
conn.autocommit = True


def q(sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchone()[0]


result = {'fixture': str(root), 'command':
          'CREATE TABLE t_guard_v5(id int PRIMARY KEY, SHARD KEY(id) SHARDS 4 REPLICAS 1)'}
result['shards_before'] = q('SELECT count(*) FROM pg_dist_shard')
result['table_before'] = q("SELECT to_regclass('public.t_guard_v5')::text")
try:
    q(result['command'])
    result['unexpected_success'] = True
except psycopg2.Error as exc:
    result['sqlstate'] = exc.pgcode
    result['error'] = str(exc)
result['shards_after'] = q('SELECT count(*) FROM pg_dist_shard')
result['table_after'] = q("SELECT to_regclass('public.t_guard_v5')::text")
conn.close()
dest = root / 'evidence'
dest.mkdir(mode=0o700, exist_ok=True)
with (dest / 'onboarding_gate.json').open('x') as f:
    json.dump(result, f, indent=2, sort_keys=True)
print(json.dumps(result, indent=2, sort_keys=True))
if (result.get('sqlstate') != '0A000' or
        result['shards_before'] != result['shards_after'] or
        result['table_before'] is not None or result['table_after'] is not None):
    raise SystemExit('Onboarding gate failed its no-side-effect assertion')
