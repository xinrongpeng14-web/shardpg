#!/usr/bin/env python3
"""Exercise the real onboarding PL/pgSQL journal in a private PG backend.

Citus catalogs and remote Raft calls are SQL fixtures. This checks local
stage/retry behavior only; it is not a Citus shard or Raft integration test.
"""

import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest


SQL = Path(__file__).resolve().parents[2] / "sql/onboarding_prepare.sql"
PG_BIN = Path(os.environ.get("SHARDPG_TEST_PG_BIN", "/work/pg-install/bin"))

SETUP = r"""
CREATE SCHEMA partdist;
CREATE FUNCTION pg_catalog.citus_is_coordinator() RETURNS boolean LANGUAGE sql AS $$ SELECT true $$;
CREATE TABLE pg_catalog.pg_dist_partition(logicalrelid oid,partmethod char);
CREATE TABLE pg_catalog.pg_dist_shard(logicalrelid oid,shardid bigint);
CREATE TABLE pg_catalog.pg_dist_placement(shardid bigint,groupid integer,shardstate integer);
CREATE TABLE pg_catalog.pg_dist_node(groupid integer,nodename text,nodeport integer,noderole text,isactive boolean);
CREATE TABLE partdist.node_map(node_id integer,hostname text,port integer,status text);
CREATE TABLE partdist.mock_cluster(cluster_uuid uuid);
INSERT INTO partdist.mock_cluster VALUES('11111111-1111-4111-8111-111111111111');
CREATE FUNCTION partdist.pg_raft_cluster_uuid() RETURNS text LANGUAGE sql AS
$$ SELECT cluster_uuid::text FROM partdist.mock_cluster $$;
CREATE TABLE partdist.mock_remote(state text,lost_reply boolean,request_calls integer,bootstrap_calls integer);
INSERT INTO partdist.mock_remote VALUES('unseen',true,0,0);
CREATE FUNCTION partdist.pg_raft_group_status()
RETURNS TABLE(group_id bigint,leader_node_id integer) LANGUAGE sql AS $$ SELECT 0::bigint,1::integer $$;
CREATE FUNCTION partdist.node_exec(p_node integer,p_cmd text,p_strict boolean DEFAULT true)
RETURNS text LANGUAGE plpgsql AS $f$
DECLARE r partdist.mock_remote%ROWTYPE;
BEGIN
  SELECT * INTO r FROM partdist.mock_remote;
  IF position('pg_raft_group_allocation_status' IN p_cmd)>0 THEN
    IF p_node<>2 THEN RAISE EXCEPTION 'status queried on wrong placement'; END IF;
    IF position((SELECT allocation_request::text FROM partdist.shardpg_onboarding_shard) IN p_cmd)=0 OR
       position('1001,2,' IN p_cmd)=0 THEN
      RAISE EXCEPTION 'status lost exact shard, placement or request UUID';
    END IF;
    IF r.state='error' THEN RAISE EXCEPTION 'injected missing remote PGraft function'; END IF;
    IF r.state='offline' THEN RETURN NULL; END IF;
    IF r.state='unseen' THEN
      RETURN '{"state":"not_observed_locally","control_index":null}';
    END IF;
    RETURN '{"state":"committed_projected","control_index":7}';
  ELSIF position('pg_raft_request_group_allocation' IN p_cmd)>0 THEN
    IF p_node<>1 THEN RAISE EXCEPTION 'allocation sent to wrong leader'; END IF;
    IF position((SELECT allocation_request::text FROM partdist.shardpg_onboarding_shard) IN p_cmd)=0 OR
       position('1001,2,' IN p_cmd)=0 THEN
      RAISE EXCEPTION 'proposal lost exact shard, placement or request UUID';
    END IF;
    UPDATE partdist.mock_remote SET state='committed',request_calls=request_calls+1;
    IF r.lost_reply THEN
      UPDATE partdist.mock_remote SET lost_reply=false;
      RETURN NULL;
    END IF;
    RETURN '{"state":"control_committed","control_index":7}';
  ELSIF position('shardpg_register_onboarding_shard' IN p_cmd)>0 THEN
    IF p_node<>2 THEN RAISE EXCEPTION 'identity queried on wrong placement'; END IF;
    RETURN '1001';
  ELSIF position('pg_raft_group_bootstrap_allocated' IN p_cmd)>0 THEN
    IF p_node<>2 THEN RAISE EXCEPTION 'bootstrap sent to wrong placement'; END IF;
    UPDATE partdist.mock_remote SET bootstrap_calls=bootstrap_calls+1;
    RETURN '{"state":"prepared_nonvoting","group_id":1001,"local_oid":12345}';
  END IF;
  RAISE EXCEPTION 'unexpected remote command: %',p_cmd;
END $f$;
"""

CASES = r"""
CREATE TABLE public.onboarding_fixture(k integer);
SELECT partdist.shardpg_install_onboarding_fence('public.onboarding_fixture'::regclass::oid);
INSERT INTO pg_catalog.pg_dist_partition VALUES('public.onboarding_fixture'::regclass,'h');
INSERT INTO pg_catalog.pg_dist_shard VALUES('public.onboarding_fixture'::regclass,1001);
INSERT INTO pg_catalog.pg_dist_placement VALUES(1001,2,1);
INSERT INTO pg_catalog.pg_dist_node VALUES(2,'worker2',5482,'primary',true);
INSERT INTO partdist.node_map VALUES(2,'worker2',5482,'active');
CREATE TEMP TABLE expected AS
 SELECT partdist.shardpg_onboarding_begin('public.onboarding_fixture'::regclass,1) AS operation_id;
DO $f$ DECLARE op uuid; request_id uuid; result jsonb; BEGIN
  SELECT operation_id INTO STRICT op FROM expected;
  SELECT allocation_request INTO STRICT request_id FROM partdist.shardpg_onboarding_shard;
  IF op IS NULL OR request_id IS NULL THEN RAISE EXCEPTION 'UUID missing before commit'; END IF;
  IF partdist.shardpg_onboarding_status(op)->>'operation_id'<>op::text THEN
    RAISE EXCEPTION 'operation lookup failed';
  END IF;
  IF (partdist.shardpg_onboarding_status(op)->>'admission_ready')::boolean THEN
    RAISE EXCEPTION 'incomplete placement advertised as ready';
  END IF;
  BEGIN
    INSERT INTO public.onboarding_fixture VALUES(1);
    RAISE EXCEPTION 'onboarding DML fence accepted a write';
  EXCEPTION WHEN check_violation THEN NULL;
  END;
  IF (SELECT count(*) FROM pg_catalog.pg_constraint
      WHERE conrelid='public.onboarding_fixture'::regclass
        AND conname='shardpg_onboarding_write_fence'
        AND contype='c' AND NOT convalidated
        AND pg_catalog.pg_get_expr(conbin,conrelid)='false')<>1 THEN
    RAISE EXCEPTION 'pending CHECK fence was not installed';
  END IF;
  UPDATE partdist.mock_cluster
     SET cluster_uuid='22222222-2222-4222-8222-222222222222';
  BEGIN
    PERFORM partdist.shardpg_onboarding_resume(op);
    RAISE EXCEPTION 'different cluster reused the allocation UUID';
  EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
  END;
  UPDATE partdist.mock_cluster
     SET cluster_uuid='11111111-1111-4111-8111-111111111111';
  UPDATE pg_catalog.pg_dist_node SET nodeport=5483;
  BEGIN
    PERFORM partdist.shardpg_onboarding_resume(op);
    RAISE EXCEPTION 'changed placement was accepted';
  EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
  END;
  IF (SELECT request_calls FROM partdist.mock_remote)<>0 THEN
    RAISE EXCEPTION 'changed placement still received an allocation';
  END IF;
  UPDATE pg_catalog.pg_dist_node SET nodeport=5482;
  UPDATE partdist.mock_remote SET state='offline';
  result:=partdist.shardpg_onboarding_resume(op);
  IF result->>'state'<>'allocation_unknown' OR
     (SELECT request_calls FROM partdist.mock_remote)<>0 THEN
    RAISE EXCEPTION 'target status outage proposed a new allocation: %',result;
  END IF;
  UPDATE partdist.mock_remote SET state='error';
  result:=partdist.shardpg_onboarding_resume(op);
  IF result->>'state'<>'allocation_unknown' OR
     position('injected missing remote PGraft function' IN result->>'reason')=0 OR
     (SELECT request_calls FROM partdist.mock_remote)<>0 THEN
    RAISE EXCEPTION 'remote compatibility failure lost concrete reason: %',result;
  END IF;
  UPDATE partdist.mock_remote SET state='unseen';
  result:=partdist.shardpg_onboarding_resume(op);
  IF result->>'state'<>'allocation_unknown' THEN
    RAISE EXCEPTION 'lost allocation reply was treated as known: %',result;
  END IF;
  IF (SELECT allocation_request FROM partdist.shardpg_onboarding_shard)<>request_id THEN
    RAISE EXCEPTION 'retry key changed after unknown result';
  END IF;
  result:=partdist.shardpg_onboarding_resume(op);
  IF result->>'state'<>'placement_prepared_nonvoting' THEN
    RAISE EXCEPTION 'same-request retry failed: %',result;
  END IF;
  IF (SELECT request_calls FROM partdist.mock_remote)<>1 OR
     (SELECT bootstrap_calls FROM partdist.mock_remote)<>1 THEN
    RAISE EXCEPTION 'same committed allocation was proposed or bootstrapped twice';
  END IF;
  result:=partdist.shardpg_onboarding_resume(op);
  IF result->>'state'<>'awaiting_membership' OR
     (SELECT state FROM partdist.shardpg_onboarding_operation)<>'awaiting_membership' THEN
    RAISE EXCEPTION 'prepared placement was advertised as complete: %',result;
  END IF;
  BEGIN
    PERFORM partdist.shardpg_onboarding_begin('public.onboarding_fixture'::regclass,1);
    RAISE EXCEPTION 'duplicate table allocation was accepted';
  EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
  END;
END $f$;
SELECT 'ONBOARDING_JOURNAL_SQL_OK';
"""


class OnboardingJournalSQLTests(unittest.TestCase):
    def test_real_sql_journal_and_reply_loss(self):
        env = dict(os.environ)
        env["LD_LIBRARY_PATH"] = str(PG_BIN.parent / "lib")
        with tempfile.TemporaryDirectory(prefix="shardpg-onboarding-sql-") as td:
            init = subprocess.run(
                [str(PG_BIN / "initdb"), "-D", td, "--no-locale", "-A", "trust"],
                env=env, capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(init.returncode, 0, init.stdout + init.stderr)
            script = " ".join(
                re.sub(r"--[^\n]*", "", SETUP + SQL.read_text() + CASES).splitlines()
            )
            run = subprocess.run(
                [str(PG_BIN / "postgres"), "--single", "-c", "allow_system_table_mods=on",
                 "-D", td, "postgres"],
                input=script + "\n", env=env, capture_output=True, text=True, timeout=60,
            )
            output = run.stdout + run.stderr
            failures = [line for line in run.stderr.splitlines()
                        if re.search(r"\b(ERROR|FATAL|PANIC):", line)]
            self.assertEqual(run.returncode, 0, "\n".join(failures[:10]) + output[-2000:])
            self.assertFalse(failures, "\n".join(failures[:10]) + output[-2000:])
            self.assertIn('= "ONBOARDING_JOURNAL_SQL_OK"', run.stdout)


if __name__ == "__main__":
    unittest.main(verbosity=2)
