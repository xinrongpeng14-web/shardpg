#!/usr/bin/env python3
"""SQL projection contract for committed control-group allocation entries.

This uses a standalone PostgreSQL fixture with a stub cluster UUID. It tests
idempotence and rejection only; no Raft quorum or durable journal is mocked as
proof of a committed allocation.
"""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
SQL = ROOT / 'pg-raft-src/sql/group_bootstrap.sql'
BIN = Path(os.environ.get('PG_BIN', '/work/pg-install/bin'))

STUBS = """
CREATE SCHEMA partdist;
CREATE TABLE partdist.node_map(node_id integer PRIMARY KEY,status text);
INSERT INTO partdist.node_map VALUES(1,'active'),(2,'active'),(3,'active');
CREATE FUNCTION partdist.pg_raft_cluster_uuid() RETURNS text LANGUAGE sql IMMUTABLE
AS $$ SELECT '51f02f06-5dad-4aa5-91ec-280ff6499f33'::text $$;
"""

CASES = """
DO $test$
DECLARE p jsonb := '{"group_id":102012,"cluster_uuid":"51f02f06-5dad-4aa5-91ec-280ff6499f33", "generation":"102013", "placement_node":2, "change_id":"39f11f87-5bbb-4e57-a62a-cbd02856031a"}'::jsonb;
        code text;
BEGIN
  IF partdist.raft_apply_group_allocate(p,7,3) IS DISTINCT FROM true THEN
    RAISE EXCEPTION 'initial allocation failed';
  END IF;
  IF partdist.raft_apply_group_allocate(p,7,3) IS DISTINCT FROM true THEN
    RAISE EXCEPTION 'identical replay failed';
  END IF;
  UPDATE partdist.node_map SET status='down' WHERE node_id=2;
  IF partdist.raft_apply_group_allocate(p,7,3) IS DISTINCT FROM true THEN
    RAISE EXCEPTION 'historical allocation could not replay while placement was down';
  END IF;
  IF (SELECT count(*) FROM partdist.raft_group_genesis)!=1 THEN
    RAISE EXCEPTION 'identical replay duplicated allocation';
  END IF;
  BEGIN
    PERFORM partdist.raft_apply_group_allocate(jsonb_set(p,'{placement_node}','3'::jsonb),7,3);
  EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE; END;
  IF code IS DISTINCT FROM '55000' THEN
    RAISE EXCEPTION 'conflicting placement was not fenced: %',code;
  END IF;
  code:=NULL;
  BEGIN
    PERFORM partdist.raft_apply_group_allocate(jsonb_set(p,'{generation}','102014'::jsonb),7,3);
  EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE; END;
  IF code IS DISTINCT FROM '22023' THEN
    RAISE EXCEPTION 'wrong generation was not fenced: %',code;
  END IF;
  code:=NULL;
  BEGIN
    PERFORM partdist.raft_apply_group_allocate(jsonb_set(p,'{cluster_uuid}',
      '"11111111-1111-4111-8111-111111111111"'::jsonb),7,3);
  EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE; END;
  IF code IS DISTINCT FROM '22023' THEN
    RAISE EXCEPTION 'foreign cluster was not fenced: %',code;
  END IF;
  code:=NULL;
  BEGIN
    PERFORM partdist.raft_apply_group_allocate(p,8,3);
  EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE; END;
  IF code IS DISTINCT FROM '55000' THEN
    RAISE EXCEPTION 'same gid at new index was not fenced: %',code;
  END IF;
END $test$;
SELECT 'GROUP_BOOTSTRAP_SQL_OK';
"""


class BootstrapProjectionTest(unittest.TestCase):
    def test_strict_idempotent_projection(self):
        env = dict(os.environ, LD_LIBRARY_PATH=str(BIN.parent / 'lib'))
        script = '\n'.join(line if line.strip() else '--' for line in
                           (STUBS + SQL.read_text() + CASES).splitlines()) + '\n'
        with tempfile.TemporaryDirectory(prefix='raft-group-bootstrap-', dir='/work') as td:
            init = subprocess.run([str(BIN / 'initdb'), '-D', td, '--no-locale',
                                   '-A', 'trust'], env=env, capture_output=True,
                                  text=True, timeout=60)
            self.assertEqual(init.returncode, 0, init.stdout + init.stderr)
            run = subprocess.run([str(BIN / 'postgres'), '--single', '-j', '-D', td,
                                  'postgres'], input=script, env=env,
                                 capture_output=True, text=True, timeout=90)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            self.assertNotRegex(run.stderr, r'\b(ERROR|FATAL|PANIC):', run.stderr[:5000])
            self.assertIn('GROUP_BOOTSTRAP_SQL_OK', run.stdout)


if __name__ == '__main__':
    unittest.main(verbosity=2)
