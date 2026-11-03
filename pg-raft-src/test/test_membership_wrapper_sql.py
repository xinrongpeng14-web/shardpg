#!/usr/bin/env python3
"""Exercise the installed group-create SQL against a disposable PG16 backend.

The C/Raft entry point is an explicit stub. This checks the SQL transaction
contract, not Raft consensus or shared-memory concurrency.
"""
from pathlib import Path
import os
import re
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
SQL = ROOT / "pg-raft-src/sql/pg_raft--1.0.sql"
UPGRADE = ROOT / "pg-raft-src/sql/membership_capability.sql"
PG_BIN = Path(os.environ.get("SHARDPG_TEST_PG_BIN", ROOT / "pg-install/bin"))
PG_LIB = Path(os.environ.get("SHARDPG_TEST_PG_LIB", ROOT / "pg-install/lib"))


def wrapper(source, qualified=False):
    prefix = r"partdist\." if qualified else ""
    pattern = (r"CREATE OR REPLACE FUNCTION\s+" + prefix +
               r"pg_raft_group_create\s*\(.*?\n\$fn\$;")
    match = re.search(pattern, source, re.I | re.S)
    if not match:
        raise AssertionError("group-create wrapper missing")
    return match.group(0)


class MembershipWrapperTest(unittest.TestCase):
    def test_upgrade_and_fresh_wrapper_match(self):
        fresh = wrapper(SQL.read_text()).replace(
            "CREATE OR REPLACE FUNCTION pg_raft_group_create(",
            "CREATE OR REPLACE FUNCTION partdist.pg_raft_group_create(", 1)
        self.assertEqual(fresh, wrapper(UPGRADE.read_text(), qualified=True))

    def test_persistent_membership_is_not_overwritten(self):
        env = dict(os.environ, LD_LIBRARY_PATH=str(PG_LIB))
        sql = r"""
CREATE SCHEMA partdist;
CREATE TABLE partdist.raft_group(group_id bigint PRIMARY KEY, members integer[] NOT NULL);
CREATE TABLE partdist.partition_map(partition_id oid PRIMARY KEY, primary_node integer, secondary_nodes integer[]);
CREATE TABLE partdist.calls(group_id bigint, members integer[]);
CREATE FUNCTION partdist.pg_raft_group_create_internal(bigint,integer[]) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO partdist.calls VALUES ($1,$2); RETURN true; END $$;
SET search_path=partdist,pg_catalog;
""" + wrapper(SQL.read_text()) + r"""
DO $$
DECLARE failed boolean; saved_state text;
BEGIN
  IF NOT partdist.pg_raft_group_create(100,ARRAY[2,3]) THEN RAISE EXCEPTION 'first create failed'; END IF;
  IF NOT partdist.pg_raft_group_create(100,ARRAY[3,2]) THEN RAISE EXCEPTION 'reordered same set failed'; END IF;
  IF (SELECT members FROM partdist.raft_group WHERE group_id=100) <> ARRAY[2,3] THEN RAISE EXCEPTION 'idempotent retry overwrote row'; END IF;
  failed:=false;
  BEGIN PERFORM partdist.pg_raft_group_create(100,ARRAY[2,4]);
  EXCEPTION WHEN feature_not_supported THEN failed:=true; END;
  IF NOT failed THEN RAISE EXCEPTION 'different members accepted'; END IF;
  IF (SELECT members FROM partdist.raft_group WHERE group_id=100) <> ARRAY[2,3] THEN RAISE EXCEPTION 'failed create changed row'; END IF;
  IF (SELECT count(*) FROM partdist.calls WHERE group_id=100) <> 2 THEN RAISE EXCEPTION 'rejected change reached C stub'; END IF;
  failed:=false;
  BEGIN PERFORM partdist.pg_raft_group_create(101,ARRAY[2,2]);
  EXCEPTION WHEN invalid_parameter_value THEN failed:=true; END;
  IF NOT failed OR EXISTS (SELECT FROM partdist.raft_group WHERE group_id=101) THEN RAISE EXCEPTION 'duplicate accepted'; END IF;
  failed:=false;
  BEGIN PERFORM partdist.pg_raft_group_create(102,ARRAY[2,NULL]::int[]);
  EXCEPTION WHEN invalid_parameter_value THEN failed:=true; END;
  IF NOT failed THEN RAISE EXCEPTION 'null member accepted'; END IF;
  failed:=false;
  BEGIN PERFORM partdist.pg_raft_group_create(103,ARRAY[65535]);
  EXCEPTION WHEN invalid_parameter_value THEN failed:=true; END;
  IF NOT failed THEN RAISE EXCEPTION 'invalid ID accepted'; END IF;
  failed:=false;
  BEGIN PERFORM partdist.pg_raft_group_create(104,ARRAY(SELECT generate_series(1,33)));
  EXCEPTION WHEN invalid_parameter_value THEN failed:=true; END;
  IF NOT failed THEN RAISE EXCEPTION 'oversize voter set accepted'; END IF;
  failed:=false;
  BEGIN PERFORM partdist.pg_raft_group_create(105,NULL);
  EXCEPTION WHEN invalid_parameter_value THEN failed:=true; END;
  IF NOT failed THEN RAISE EXCEPTION 'unknown voters accepted'; END IF;
  INSERT INTO partdist.raft_group VALUES (106,ARRAY[]::integer[]);
  failed:=false;
  BEGIN PERFORM partdist.pg_raft_group_create(106,ARRAY[2,3]);
  EXCEPTION WHEN feature_not_supported THEN failed:=true; END;
  IF NOT failed OR (SELECT members FROM partdist.raft_group WHERE group_id=106) <> ARRAY[]::integer[] THEN
    RAISE EXCEPTION 'unknown existing voters silently overwritten';
  END IF;
  INSERT INTO partdist.partition_map VALUES (107,2,ARRAY[3]);
  IF NOT partdist.pg_raft_group_create(107,NULL) OR
     (SELECT members FROM partdist.raft_group WHERE group_id=107) <> ARRAY[2,3] THEN
    RAISE EXCEPTION 'valid initial partition-map membership failed';
  END IF;
END $$;
SELECT 'MEMBERSHIP_WRAPPER_OK';
"""
        # Single-user -j ends a statement on an empty line. Retain the original
        # newlines so adjacent SQL string literals keep PostgreSQL semantics.
        sql = "\n".join(line if line.strip() else "--" for line in sql.splitlines()) + "\n"
        with tempfile.TemporaryDirectory(prefix="raft-membership-sql-") as td:
            init = subprocess.run([str(PG_BIN / "initdb"), "-D", td, "--no-locale", "-A", "trust"],
                                  env=env, capture_output=True, text=True, timeout=60)
            self.assertEqual(init.returncode, 0, init.stdout + init.stderr)
            run = subprocess.run([str(PG_BIN / "postgres"), "--single", "-j", "-D", td, "postgres"],
                                 input=sql, env=env, capture_output=True, text=True, timeout=120)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            self.assertNotRegex(run.stderr, r"\b(ERROR|FATAL|PANIC):", run.stderr[:5000])
            self.assertIn('= "MEMBERSHIP_WRAPPER_OK"', run.stdout)


if __name__ == "__main__":
    unittest.main(verbosity=2)
