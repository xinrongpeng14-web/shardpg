#!/usr/bin/env python3
"""Exercise the actual PL/pgSQL state machine in an isolated PG16 backend.

No running server, TCP socket, Docker, or compiler is needed. C/Raft/TSO/RPC
boundaries are explicit SQL doubles. This is NOT a replication or C-hook test.
The temporary database is removed after the run; existing clusters are untouched.
"""
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]
SQL = ROOT / "pg-partdist-src/sql/first_shard_coordinator.sql"
PG_BIN = Path(os.environ.get("SHARDPG_TEST_PG_BIN", ROOT / "pg-install/bin"))

STUBS = r"""
CREATE SCHEMA partdist;
CREATE FUNCTION partdist.dtx_assert_standalone_add() RETURNS void LANGUAGE plpgsql AS $$ BEGIN RETURN; END $$;
CREATE FUNCTION partdist.shard_clog_status(oid,bigint) RETURNS integer LANGUAGE sql AS $$ SELECT 0 $$;
CREATE TABLE partdist.events(seq bigserial, event text);
CREATE TABLE partdist.rpc_gate(fail boolean);
INSERT INTO partdist.rpc_gate VALUES(false);
CREATE TABLE partdist.tso_gate(fail boolean);
INSERT INTO partdist.tso_gate VALUES(false);
CREATE SEQUENCE partdist.timestamps START 100;
CREATE TABLE partdist.dtx_participant(dtxid bigint,gid text,gsids bigint[],coord_gsid bigint,noted_at timestamptz DEFAULT now(),PRIMARY KEY(dtxid,gid));
CREATE TABLE partdist.dtx_decision(dtxid bigint PRIMARY KEY,coord_gsid bigint,verdict integer,commit_ts bigint,participants bigint[],decided_plsn bigint NOT NULL,acked bigint[] NOT NULL DEFAULT '{}');
CREATE TABLE partdist.node_map(hostname text,port integer);
INSERT INTO partdist.node_map VALUES('worker1',5433),('worker2',5434);
CREATE TABLE partdist.shard_identity(global_shard_id bigint PRIMARY KEY,local_oid oid UNIQUE);
INSERT INTO partdist.shard_identity VALUES (10,100),(20,200),(90,900);
CREATE TABLE partdist.mock_parwal(
 oid oid,plsn bigint,kind integer,dtxid bigint,coord_gsid bigint,commit_ts bigint,verdict integer,participants bigint[],
 committed boolean NOT NULL DEFAULT true,PRIMARY KEY(oid,plsn));
CREATE FUNCTION partdist.pg_raft_group_committed_plsn(bigint) RETURNS bigint LANGUAGE sql AS $$
 SELECT coalesce(max(m.plsn),0) FROM partdist.mock_parwal m JOIN partdist.shard_identity i ON i.local_oid=m.oid
 WHERE i.global_shard_id=$1 AND m.committed $$;
CREATE FUNCTION partdist.pg_raft_group_committed_data(bigint,bigint,bigint)
 RETURNS TABLE(plsn bigint,info integer,flags integer,record_hex text) LANGUAGE sql AS $$
 SELECT m.plsn,42,4,encode(convert_to(row_to_json(m)::text,'UTF8'),'hex')
 FROM partdist.mock_parwal m JOIN partdist.shard_identity i ON i.local_oid=m.oid
 WHERE i.global_shard_id=$1 AND m.committed AND m.plsn>$2 AND m.plsn<=$3 $$;
CREATE FUNCTION partdist.partwal_read_dtx_record_required(oid,bigint,integer,integer,bytea)
 RETURNS TABLE(kind integer,dtxid bigint,coord_gsid bigint,commit_ts bigint,verdict integer,participants bigint[])
 LANGUAGE plpgsql AS $$ BEGIN
 RETURN QUERY SELECT m.kind,m.dtxid,m.coord_gsid,m.commit_ts,m.verdict,m.participants
 FROM partdist.mock_parwal m WHERE m.oid=$1 AND m.plsn=$2 AND m.committed
 AND $3=42 AND $4=4 AND convert_to(row_to_json(m)::text,'UTF8')=$5;
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='mock committed descriptor and ParWAL differ'; END IF;
 END $$;
CREATE FUNCTION partdist.dtx_refresh_required(bigint) RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN
 PERFORM partdist.dtx_reindex_committed($1,i.local_oid,partdist.pg_raft_group_committed_plsn($1))
 FROM partdist.shard_identity i WHERE i.global_shard_id=$1;
 RETURN FOUND;
END $$;
CREATE FUNCTION partdist.dtx_refresh(bigint) RETURNS boolean LANGUAGE sql AS $$ SELECT partdist.dtx_refresh_required($1) $$;
CREATE FUNCTION partdist.pg_raft_dtx_driver_is_sealed(bigint,bigint) RETURNS boolean LANGUAGE sql AS $$ SELECT false $$;
CREATE FUNCTION partdist.confirm_drop_catalog_task() RETURNS boolean LANGUAGE sql AS $$ SELECT false $$;
CREATE FUNCTION partdist.dtx_dispatch_driver_terminals() RETURNS integer LANGUAGE sql AS $$ SELECT 0 $$;
CREATE FUNCTION partdist.dtx_driver_outcome_committed(bigint,bigint)
 RETURNS TABLE(verdict integer,commit_ts bigint,decided_plsn bigint) LANGUAGE sql AS $$
 SELECT NULL::integer,NULL::bigint,NULL::bigint WHERE false $$;
CREATE FUNCTION partdist.pg_raft_registered_node_identities() RETURNS jsonb LANGUAGE sql AS $$
 SELECT '[{"state":"active","node_id":1,"hostname":"worker1","port":5433,"cluster_uuid":"cluster","system_identifier":"1","incarnation":"worker1"},
          {"state":"active","node_id":2,"hostname":"worker2","port":5434,"cluster_uuid":"cluster","system_identifier":"2","incarnation":"worker2"}]'::jsonb $$;
CREATE FUNCTION partdist.pg_raft_group_status() RETURNS TABLE(group_id bigint,state text) LANGUAGE sql AS $$ SELECT 10::bigint,'leader'::text UNION ALL SELECT 20,'leader' UNION ALL SELECT 30,'follower' $$;
CREATE FUNCTION partdist.dtx_rpc(host text,port integer,q text) RETURNS text LANGUAGE plpgsql AS $$ BEGIN
 IF (SELECT fail FROM partdist.rpc_gate) THEN RAISE EXCEPTION 'injected unavailable participant'; END IF;
 IF NOT EXISTS(SELECT FROM jsonb_array_elements(partdist.pg_raft_registered_node_identities()) n
   WHERE n->>'hostname'=host AND (n->>'port')::integer=port AND position(n->>'incarnation' IN q)>0)
   OR q NOT LIKE 'SELECT partdist.dtx_finish_decision_identity(%' THEN
   RAISE EXCEPTION 'unexpected identity-bound delivery';
 END IF;
 INSERT INTO partdist.events(event) VALUES('rpc');
 RETURN 't';
END $$;
CREATE FUNCTION partdist.dtx_tso_rpc(q text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE answer text; removed boolean;
BEGIN
 IF q LIKE 'WITH removed AS (DELETE FROM partdist.dtx_route WHERE gxid=%' THEN
  EXECUTE q INTO removed;
  RETURN CASE WHEN removed THEN 't' ELSE 'f' END;
 END IF;
 EXECUTE q INTO answer;
 RETURN answer;
END $$;
CREATE FUNCTION partdist.dtx_self(q text) RETURNS text LANGUAGE plpgsql AS $$ DECLARE r text; BEGIN EXECUTE q INTO r; RETURN r; END $$;
CREATE FUNCTION partdist.dtx_branch_inventory() RETURNS jsonb LANGUAGE plpgsql AS $$ BEGIN
 RAISE EXCEPTION 'legacy branch inventory is outside this SQL fixture'; END $$;
CREATE FUNCTION partdist.dtx_driver_protocol_status() RETURNS jsonb LANGUAGE plpgsql AS $$ BEGIN
 RAISE EXCEPTION 'legacy driver status is outside this SQL fixture'; END $$;
CREATE FUNCTION partdist.dtx_wait_votes(x bigint,ms integer) RETURNS text LANGUAGE plpgsql AS $$ BEGIN
 RETURN CASE WHEN ms>0 THEN partdist.dtx_votes(x) ELSE 'TIMEOUT' END; END $$;
CREATE FUNCTION partdist.dtx_commit_ts() RETURNS bigint LANGUAGE plpgsql AS $$ BEGIN IF (SELECT fail FROM partdist.tso_gate) THEN RAISE EXCEPTION 'injected unavailable TSO'; END IF; INSERT INTO partdist.events(event) VALUES('tso'); RETURN nextval('partdist.timestamps'); END $$;
CREATE FUNCTION partdist.dtx_pending_exists(bigint) RETURNS boolean LANGUAGE sql AS $$ SELECT false $$;
CREATE FUNCTION partdist.dtx_apply_decision(bigint,integer,bigint) RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$;
CREATE FUNCTION partdist.mock_append(c bigint,x bigint,k integer,v integer,ts bigint,ps bigint[]) RETURNS void
 LANGUAGE plpgsql AS $$ BEGIN
 INSERT INTO partdist.mock_parwal(oid,plsn,kind,dtxid,coord_gsid,commit_ts,verdict,participants)
 SELECT local_oid,partdist.pg_raft_group_committed_plsn(c)+1,k,x,c,ts,v,ps
 FROM partdist.shard_identity WHERE global_shard_id=c;
 IF NOT FOUND THEN RAISE EXCEPTION 'fixture lacks coordinator %',c; END IF;
 PERFORM partdist.dtx_refresh_required(c);
END $$;
CREATE FUNCTION partdist.dtx_choose_commit(c bigint,x bigint,ps bigint[]) RETURNS integer LANGUAGE plpgsql AS $$
BEGIN
 IF EXISTS(SELECT FROM partdist.dtx_outcome WHERE dtxid=x) THEN
  RETURN (SELECT verdict FROM partdist.dtx_outcome WHERE dtxid=x);
 END IF;
 INSERT INTO partdist.events(event) VALUES('decision');
 PERFORM partdist.mock_append(c,x,6,1,0,ps);
 RETURN 1;
END $$;
-- This native C boundary attaches a timestamp only to the matching committed
-- choice. The real PostgreSQL/Raft lock-order test uses two live backends.
CREATE FUNCTION partdist.dtx_record_commit(c bigint,x bigint,ps bigint[],ts bigint) RETURNS bigint
LANGUAGE plpgsql AS $$ DECLARE found_ts bigint; BEGIN
 PERFORM partdist.dtx_refresh_required(c);
 SELECT commit_ts INTO found_ts FROM partdist.dtx_outcome
 WHERE coord_gsid=c AND dtxid=x AND participants=ps AND verdict=1 AND chosen_plsn>0;
 IF NOT FOUND OR ts<=0 THEN RAISE EXCEPTION 'missing matching choice'; END IF;
 IF found_ts>0 THEN RETURN found_ts; END IF;
 PERFORM partdist.dtx_decide(c,x,1,ps,ts);
 RETURN (SELECT commit_ts FROM partdist.dtx_effective_decision WHERE dtxid=x);
END $$;
CREATE FUNCTION partdist.dtx_decide(c bigint,x bigint,v integer,ps bigint[],ts bigint) RETURNS integer LANGUAGE plpgsql AS $$
BEGIN
 IF v=2 AND EXISTS(SELECT FROM partdist.dtx_outcome WHERE dtxid=x AND chosen_plsn>0) THEN RETURN 0; END IF;
 IF EXISTS(SELECT FROM partdist.dtx_outcome WHERE dtxid=x AND decided_plsn>0) THEN
  RETURN (SELECT verdict FROM partdist.dtx_outcome WHERE dtxid=x);
 END IF;
 INSERT INTO partdist.events(event) VALUES('timestamp');
 PERFORM partdist.mock_append(c,x,2,v,ts,ps);
 RETURN v;
END $$;
"""

CASES = r"""
DO $$ BEGIN
  IF partdist.dtx_route_claim(1,20) <> 20 OR partdist.dtx_route_claim(1,10) <> 20 THEN
    RAISE EXCEPTION 'first arrival was replaced by a smaller shard';
  END IF;
END $$;
SELECT partdist.dtx_enlist(1,20,'a','worker1',5433,ARRAY[20]::bigint[]);
SELECT partdist.dtx_enlist(1,20,'b','worker2',5434,ARRAY[10]::bigint[]);

BEGIN;
DO $enlist$
DECLARE original_tid tid; current_tid tid; registered bigint[];
BEGIN
  SELECT ctid INTO STRICT original_tid FROM partdist.dtx_coord_branch WHERE dtxid=1 AND gid='a';
  PERFORM partdist.dtx_enlist(1,20,'a','worker1',5433,ARRAY[20]::bigint[]);
  SELECT ctid INTO STRICT current_tid FROM partdist.dtx_coord_branch WHERE dtxid=1 AND gid='a';
  IF current_tid <> original_tid THEN RAISE EXCEPTION 'duplicate enlistment rewrote the branch'; END IF;
  PERFORM partdist.dtx_enlist(1,20,'a','worker1',5433,ARRAY[10,20]::bigint[]);
  SELECT ctid,gsids INTO STRICT current_tid,registered FROM partdist.dtx_coord_branch WHERE dtxid=1 AND gid='a';
  IF current_tid = original_tid OR registered <> ARRAY[10,20]::bigint[] THEN
    RAISE EXCEPTION 'expanded branch was not recorded';
  END IF;
END $enlist$;

ROLLBACK;

DO $$ BEGIN
  IF partdist.dtx_votes(1) <> 'WAIT' THEN RAISE EXCEPTION 'missing votes accepted'; END IF;
  BEGIN
    PERFORM partdist.dtx_enlist(1,20,'a','worker2',5434,ARRAY[20]::bigint[]);
    RAISE EXCEPTION USING ERRCODE='XX999',MESSAGE='branch identity mutation accepted';
  EXCEPTION WHEN raise_exception THEN NULL;
  END;
END $$;
SELECT partdist.dtx_seal(1);
DO $$ BEGIN
  BEGIN
    PERFORM partdist.dtx_enlist(1,20,'late','worker1',5433,ARRAY[10]::bigint[]);
    RAISE EXCEPTION USING ERRCODE='XX999',MESSAGE='late enlistment accepted';
  EXCEPTION WHEN raise_exception THEN NULL;
  END;
END $$;
SELECT partdist.dtx_vote(1,'a',true);
DO $$ BEGIN
  IF partdist.dtx_votes(1) <> 'WAIT' THEN RAISE EXCEPTION 'partial votes accepted'; END IF;
  BEGIN
    PERFORM partdist.dtx_vote(1,'unknown',true);
    RAISE EXCEPTION USING ERRCODE='XX999',MESSAGE='unknown vote accepted';
  EXCEPTION WHEN raise_exception THEN NULL;
  END;
  BEGIN
    PERFORM partdist.dtx_vote(1,'a',false);
    RAISE EXCEPTION USING ERRCODE='XX999',MESSAGE='conflicting vote accepted';
  EXCEPTION WHEN raise_exception THEN NULL;
  END;
END $$;
SELECT partdist.dtx_vote(1,'b',true);
SELECT partdist.dtx_vote(1,'b',true);
DO $$ DECLARE ts bigint; again bigint; BEGIN
  IF partdist.dtx_votes(1) <> 'READY' THEN RAISE EXCEPTION 'complete votes rejected'; END IF;
  ts:=partdist.dtx_coordinate(1);
  again:=partdist.dtx_coordinate(1);
  IF ts<>100 OR again<>ts THEN RAISE EXCEPTION 'commit timestamp changed on retry'; END IF;
  IF (SELECT array_agg(event ORDER BY seq) FROM partdist.events) <> ARRAY['decision','tso','timestamp'] THEN
    RAISE EXCEPTION 'commit sent RPCs synchronously or timestamp ordering wrong';
  END IF;
  IF (SELECT participants FROM partdist.dtx_decision WHERE dtxid=1) <> ARRAY[10,20]::bigint[] THEN
    RAISE EXCEPTION 'coordinator lost a participant';
  END IF;
  IF partdist.dtx_record_commit(20,1,ARRAY[10,20]::bigint[],999)<>ts THEN
    RAISE EXCEPTION 'racing commit retry returned a different timestamp';
  END IF;
  UPDATE partdist.rpc_gate SET fail=true;
  IF partdist.dtx_dispatch()<>0 OR NOT EXISTS(SELECT FROM partdist.dtx_coord_tx WHERE dtxid=1)
     OR NOT EXISTS(SELECT FROM partdist.dtx_decision WHERE dtxid=1) THEN
    RAISE EXCEPTION 'failed dispatch lost durable work';
  END IF;
  UPDATE partdist.rpc_gate SET fail=false;
  IF partdist.dtx_dispatch()<>2 THEN RAISE EXCEPTION 'asynchronous outbox not dispatched'; END IF;
  IF EXISTS(SELECT FROM partdist.dtx_coord_tx WHERE dtxid=1) THEN
    RAISE EXCEPTION 'completed coordinator registration not reclaimed';
  END IF;
END $$;
SELECT partdist.dtx_note_participant(5,'shardpg_fc_5_20_1',ARRAY[10]::bigint[]);
DO $$ BEGIN
  IF (SELECT coord_gsid FROM partdist.dtx_participant WHERE dtxid=5)<>20 THEN
    RAISE EXCEPTION 'prepare registration lost coordinator';
  END IF;
END $$;

-- A crash or unavailable TSO after the autonomous decision cannot undo COMMIT.
TRUNCATE partdist.events;
SELECT partdist.dtx_choose_commit(20,6,ARRAY[10,20]::bigint[]);
UPDATE partdist.tso_gate SET fail=true;
DO $$ BEGIN
  BEGIN
    PERFORM partdist.dtx_coordinate(6);
    RAISE EXCEPTION USING ERRCODE='XX999',MESSAGE='unavailable TSO accepted';
  EXCEPTION WHEN raise_exception THEN NULL;
  END;
  IF NOT EXISTS(SELECT FROM partdist.dtx_commit_decided WHERE dtxid=6)
     OR EXISTS(SELECT FROM partdist.dtx_decision WHERE dtxid=6)
     OR EXISTS(SELECT FROM partdist.dtx_peek(20,6)) THEN
    RAISE EXCEPTION 'pending COMMIT lost or exposed before receiving its timestamp';
  END IF;
  IF partdist.dtx_decide(20,6,2,ARRAY[10,20]::bigint[],0)<>0 THEN
    RAISE EXCEPTION 'durable COMMIT could be aborted';
  END IF;
END $$;
-- No volatile coordinator registration is available after failover.
UPDATE partdist.rpc_gate SET fail=true;
SELECT partdist.dtx_dispatch();
DO $$ BEGIN
  IF EXISTS(SELECT FROM partdist.dtx_decision WHERE dtxid=6)
     OR EXISTS(SELECT FROM partdist.events WHERE event IN ('tso','timestamp','rpc')) THEN
    RAISE EXCEPTION 'timestamp-less COMMIT dispatched';
  END IF;
END $$;
UPDATE partdist.tso_gate SET fail=false;
SELECT partdist.dtx_dispatch();
DO $$ DECLARE ts bigint; BEGIN
  SELECT commit_ts INTO STRICT ts FROM partdist.dtx_decision WHERE dtxid=6;
  IF ts<=0 OR partdist.dtx_coordinate(6)<>ts THEN
    RAISE EXCEPTION 'recovered timestamp changed';
  END IF;
  IF (SELECT array_agg(event ORDER BY seq) FROM partdist.events)
       <> ARRAY['decision','tso','timestamp'] THEN
    RAISE EXCEPTION 'recovery violated decision/timestamp ordering';
  END IF;
END $$;
UPDATE partdist.rpc_gate SET fail=false;
DO $$ BEGIN
  IF NOT EXISTS(SELECT FROM partdist.dtx_dispatch_retry WHERE dtxid=6) THEN
    RAISE EXCEPTION 'failed delivery did not retain a retry row';
  END IF;
END $$;
UPDATE partdist.dtx_dispatch_retry SET next_attempt='-infinity' WHERE dtxid=6;
SELECT partdist.dtx_dispatch();
DO $$ BEGIN
  IF NOT EXISTS(SELECT FROM partdist.events WHERE event='rpc') THEN
    RAISE EXCEPTION 'recovered COMMIT was not dispatched';
  END IF;
  BEGIN
    PERFORM partdist.dtx_record_commit(20,7,ARRAY[20]::bigint[],200);
    RAISE EXCEPTION USING ERRCODE='XX999',MESSAGE='timestamp before decision accepted';
  EXCEPTION WHEN raise_exception THEN NULL;
  END;
END $$;

-- Quorum bytes survive a rollback of their SQL indexes; the durable replay
-- cursor must roll back with the indexes and never include an uncommitted tail.
INSERT INTO partdist.mock_parwal VALUES
 (900,1,6,80,90,0,1,ARRAY[90]::bigint[],true),
 (900,2,2,80,90,500,1,ARRAY[90]::bigint[],true),
 (900,3,5,80,90,0,0,NULL,true),
 (900,4,6,81,90,0,1,ARRAY[90]::bigint[],false);
DO $$ BEGIN
  BEGIN
    PERFORM partdist.dtx_reindex_committed(90,900::oid,1);
    IF NOT EXISTS(SELECT FROM partdist.dtx_commit_decided WHERE dtxid=80) THEN
      RAISE EXCEPTION 'injected rollback could not observe the written index';
    END IF;
    RAISE EXCEPTION USING ERRCODE='XX998',MESSAGE='injected transaction rollback after indexing';
  EXCEPTION WHEN SQLSTATE 'XX998' THEN NULL;
  END;
  IF EXISTS(SELECT FROM partdist.dtx_commit_decided WHERE dtxid=80)
     OR EXISTS(SELECT FROM partdist.dtx_decision_replay WHERE coord_gsid=90) THEN
    RAISE EXCEPTION 'index and replay cursor were not rolled back together';
  END IF;
  PERFORM partdist.dtx_reindex_committed(90,900::oid,1);
  IF NOT EXISTS(SELECT FROM partdist.dtx_commit_decided WHERE dtxid=80)
     OR EXISTS(SELECT FROM partdist.dtx_decision WHERE dtxid=80) THEN
    RAISE EXCEPTION 'pending decision replayed as a timestamped decision';
  END IF;
  PERFORM partdist.dtx_reindex_committed(90,900::oid,2);
  IF (SELECT commit_ts FROM partdist.dtx_decision WHERE dtxid=80) IS DISTINCT FROM 500 THEN
    RAISE EXCEPTION 'durable timestamp not recovered';
  END IF;
  PERFORM partdist.dtx_reindex_committed(90,900::oid,3);
  PERFORM partdist.dtx_reindex_committed(90,900::oid,3);
  IF EXISTS(SELECT FROM partdist.dtx_decision WHERE dtxid=80)
     OR EXISTS(SELECT FROM partdist.dtx_commit_decided WHERE dtxid IN (80,81))
     OR EXISTS(SELECT FROM partdist.dtx_outcome WHERE dtxid=81)
     OR (SELECT forgotten_plsn FROM partdist.dtx_outcome WHERE dtxid=80) IS DISTINCT FROM 3
     OR (SELECT commit_ts FROM partdist.dtx_peek(90,80)) IS DISTINCT FROM 500 THEN
    RAISE EXCEPTION 'FORGET resurrected COMMIT or uncommitted tail was applied';
  END IF;
END $$;
SELECT partdist.dtx_enlist(2,10,'bad','worker1',5433,ARRAY[10]::bigint[]);
SELECT partdist.dtx_vote(2,'bad',false);
DO $$ BEGIN
  IF partdist.dtx_votes(2)<>'ABORT' THEN RAISE EXCEPTION 'failed branch accepted'; END IF;
  BEGIN
    PERFORM partdist.dtx_enlist(3,30,'notleader','worker1',5433,ARRAY[30]::bigint[]);
    RAISE EXCEPTION USING ERRCODE='XX999',MESSAGE='follower became coordinator';
  EXCEPTION WHEN raise_exception THEN NULL;
  END;
  BEGIN
    PERFORM partdist.dtx_finish_decision(1,20,1,0);
    RAISE EXCEPTION USING ERRCODE='XX999',MESSAGE='zero timestamp commit accepted';
  EXCEPTION WHEN raise_exception THEN NULL;
  END;
END $$;
SELECT 'FIRST_SHARD_STATE_MACHINE_OK';
"""


class CoordinatorSQLTests(unittest.TestCase):
    def test_actual_sql_state_machine(self):
        env = dict(os.environ)
        env["LD_LIBRARY_PATH"] = str(PG_BIN.parent / "lib")
        script = SQL.read_text()
        # Replace only C ABI declarations, not the PL/pgSQL under test.
        script = re.sub(r"CREATE OR REPLACE FUNCTION[^;]+?LANGUAGE c[^;]*;", "", script,
                        flags=re.S | re.I)
        # Preserve multiline bodies and terminate commands with a blank line in -j mode.
        script = re.sub(r"^--[^\n]*", "", script, flags=re.M)
        setup = STUBS
        cases = re.sub(r"^--[^\n]*", "", CASES, flags=re.M)
        with tempfile.TemporaryDirectory(prefix="shardpg-first-coord-sql-") as td:
            init = subprocess.run([str(PG_BIN / "initdb"), "-D", td,
                                   "--no-locale", "-A", "trust"], env=env,
                                  capture_output=True, text=True, timeout=60)
            self.assertEqual(init.returncode, 0, init.stdout + init.stderr)
            run = subprocess.run([str(PG_BIN / "postgres"), "--single", "-j",
                                  "-D", td, "postgres"], input=setup+"\n\n"+script+"\n\n"+cases+"\n\n",
                                 env=env, capture_output=True, text=True, timeout=60)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            self.assertNotRegex(run.stderr, r"\b(ERROR|FATAL|PANIC):", run.stdout + run.stderr)
            self.assertIn('= "FIRST_SHARD_STATE_MACHINE_OK"', run.stdout)

    def test_install_script_matches_upgrade(self):
        for package, module in (("pg-partdist-src", "first_shard_coordinator"),
                                ("pg-raft-src", "first_shard_decision")):
            with self.subTest(module=module):
                sql_dir = ROOT / package / "sql"
                extension = package.removesuffix("-src").replace("-", "_")
                install = (sql_dir / f"{extension}--1.0.sql").read_text()
                start = f"-- BEGIN {module}.sql (keep in sync with standalone upgrade)\n"
                end = f"-- END {module}.sql\n"
                self.assertEqual(install.count(start), 1)
                self.assertEqual(install.count(end), 1)
                before_end = install.split(start, 1)[1].split(end, 1)[0]
                self.assertEqual(before_end, (sql_dir / f"{module}.sql").read_text())



if __name__ == "__main__":
    unittest.main(verbosity=2)
