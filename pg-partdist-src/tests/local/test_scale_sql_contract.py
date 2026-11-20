#!/usr/bin/env python3
"""Exercise scale operations in a disposable PG16 single-user database.

The tested PL/pgSQL is read from the extension's installation script. All
network, Raft, Citus and persistent cluster state are explicit SQL stubs. This
checks branching/rollback contracts, not distributed correctness or quorum.
"""
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]
SOURCE = ROOT / 'pg-partdist-src/sql/pg_partdist--1.0.sql'


def sql_function_at(name, occurrence=0, source=None):
    source = SOURCE.read_text() if source is None else source
    pattern = (r'CREATE OR REPLACE FUNCTION\s+' + re.escape(name) +
               r'\s*\([^;]*?\bAS\s+\$fn\$.*?\$fn\$;')
    matches = list(re.finditer(pattern, source, flags=re.I | re.S))
    if len(matches) <= occurrence:
        raise AssertionError(f'cannot extract function {name} occurrence {occurrence}')
    return matches[occurrence].group(0)


def sql_function(name, source=None):
    return sql_function_at(name, 0, source)


STUBS = r"""
CREATE SCHEMA partdist;
CREATE SCHEMA shardpg;
CREATE TABLE pg_catalog.pg_dist_local_group(groupid integer);
INSERT INTO pg_catalog.pg_dist_local_group VALUES (0);
CREATE TABLE pg_catalog.pg_dist_node(
  nodeid integer, groupid integer, nodename text, nodeport integer,
  noderole text, isactive boolean);
INSERT INTO pg_catalog.pg_dist_node VALUES
  (1,0,'master',5432,'primary',true),(2,2,'worker1',5433,'primary',true);
CREATE TABLE pg_catalog.pg_dist_placement(groupid integer);
CREATE TABLE partdist.node_map(node_id integer PRIMARY KEY,hostname text,port integer,status text);
CREATE TABLE partdist.partition_map(partition_id oid,primary_node integer,
  secondary_nodes integer[],primary_term bigint);
CREATE TABLE partdist.mock_raft(group_id bigint, members integer[]);
CREATE TABLE partdist.mock_peer(node_id integer, peers text);
CREATE SEQUENCE partdist.remote_calls;
CREATE SEQUENCE partdist.cleanup_calls;
CREATE SEQUENCE partdist.config_mutations;
CREATE SEQUENCE partdist.raft_proposals;
CREATE SEQUENCE partdist.hold_calls;
CREATE SEQUENCE partdist.citus_admin_calls;
CREATE SEQUENCE partdist.citus_actual_calls;
CREATE SEQUENCE partdist.identity_calls;
CREATE SEQUENCE partdist.metadata_snapshots;
CREATE OR REPLACE FUNCTION pg_catalog.pg_sleep(double precision)
RETURNS void LANGUAGE plpgsql AS $$ BEGIN RETURN; END $$;
CREATE FUNCTION pg_catalog.citus_is_coordinator() RETURNS boolean LANGUAGE sql AS
  $$ SELECT groupid=0 FROM pg_catalog.pg_dist_local_group LIMIT 1 $$;
CREATE FUNCTION pg_catalog.citus_add_node(p_host text,p_port integer)
RETURNS integer LANGUAGE plpgsql AS $$
BEGIN
  IF current_setting('mock.admin',true)='execute_fixed_sql'
     AND current_setting('shardpg.first_shard_coordinator',true) <> 'off' THEN
    RAISE EXCEPTION 'isolated management protocol was not configured before Citus registration';
  END IF;
  PERFORM nextval('partdist.citus_actual_calls');
  INSERT INTO pg_catalog.pg_dist_node VALUES (3,3,p_host,p_port,'primary',true);
  RETURN 3;
END $$;
CREATE FUNCTION shardpg.node_name(n integer) RETURNS text LANGUAGE sql AS
  $$ SELECT CASE WHEN n=1 THEN 'master' ELSE 'worker'||(n-1) END $$;
CREATE FUNCTION partdist.dtx_coordinate(bigint) RETURNS bigint LANGUAGE sql AS $$ SELECT 1::bigint $$;
CREATE FUNCTION partdist.dtx_choose_commit(bigint,bigint,bigint[]) RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$;
CREATE FUNCTION partdist.dtx_router_hooks_ready() RETURNS boolean LANGUAGE sql AS
  $$ SELECT coalesce(nullif(current_setting('mock.local_hooks',true),''),'true')::boolean $$;
CREATE FUNCTION partdist.pg_raft_cluster_uuid() RETURNS uuid LANGUAGE sql AS
  $$ SELECT '12345678-1234-4234-8234-1234567890ab'::uuid $$;
CREATE FUNCTION partdist.pg_raft_bootstrap_voters() RETURNS text LANGUAGE sql AS
  $$ SELECT '1,2'::text $$;
-- This double isolates the SQL state machine. The real C guard, including
-- its top-level SQL/privilege checks, must be tested on the live extension.
CREATE FUNCTION partdist.dtx_assert_standalone_add() RETURNS void LANGUAGE plpgsql AS $$ BEGIN RETURN; END $$;
CREATE FUNCTION partdist.addr_exec(host text,port integer,cmd text,strict boolean DEFAULT true)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE outval text;
BEGIN
  PERFORM nextval('partdist.remote_calls');
  IF cmd LIKE 'SELECT jsonb_build_object(%' AND cmd LIKE '%target_entries%' THEN
    RETURN (SELECT jsonb_build_object(
      'node_id', (CASE port WHEN 5432 THEN 1 WHEN 5433 THEN 2 ELSE 3 END)::text,
      'peers', coalesce((SELECT peers FROM partdist.mock_peer WHERE node_id=CASE port WHEN 5432 THEN 1 WHEN 5433 THEN 2 ELSE 3 END),''),
      'target_entries', CASE WHEN host=nullif(current_setting('mock.missing_target_host',true),'') THEN 0
         ELSE (SELECT count(*) FROM partdist.node_map nm WHERE nm.node_id=3 AND nm.hostname='newworker' AND nm.port=5434 AND nm.status='active') END,
      'endpoint_entries', (SELECT count(*) FROM partdist.node_map nm WHERE nm.hostname='newworker' AND nm.port=5434),
      'group0', CASE WHEN host=nullif(current_setting('mock.bad_group_host',true),'') THEN '[]'::jsonb
         ELSE jsonb_build_array(jsonb_build_object(
          'state',CASE WHEN current_setting('mock.no_group_leader',true)='true' THEN 'follower'
                       WHEN host=nullif(current_setting('mock.extra_leader_host',true),'') THEN 'leader'
                       WHEN port=5432 THEN 'leader' ELSE 'follower' END,
          'leader',CASE WHEN host=nullif(current_setting('mock.bad_leader_host',true),'') THEN 9
                        WHEN host=nullif(current_setting('mock.divergent_leader_host',true),'')
                          OR host=nullif(current_setting('mock.mismatched_leader_host',true),'') THEN 3 ELSE 1 END,
          'size', cardinality(string_to_array((SELECT peers FROM partdist.mock_peer WHERE node_id=CASE port WHEN 5432 THEN 1 WHEN 5433 THEN 2 ELSE 3 END),',')),
          'applied',CASE WHEN host=nullif(current_setting('mock.behind_host',true),'') THEN 3 ELSE 10 END)) END)::text);
  END IF;
  IF cmd LIKE 'SELECT jsonb_build_object(%' THEN
    PERFORM nextval('partdist.metadata_snapshots');
    RETURN (SELECT jsonb_build_object(
      'user',current_user::text,'database',current_database()::text,'superuser',true,
      'coordinator',CASE WHEN current_setting('mock.snapshot_drift',true)='true'
           AND (SELECT last_value FROM partdist.metadata_snapshots)>1 THEN false
           ELSE coalesce(nullif(current_setting('mock.coordinator',true),''),'true')::boolean END,
      'raft_id',current_setting('pg_raft.node_id'),
      'coordinator_id',current_setting('pg_raft.coordinator_node_id'),
      'nodes',coalesce(jsonb_agg(jsonb_build_object(
        'id',nodeid,'group',groupid,'host',nodename,'port',nodeport,
        'role',noderole,'active',isactive,'hasmetadata',true,
        'synced',CASE WHEN nodename='worker1' THEN
          coalesce(nullif(current_setting('mock.metadata_synced',true),''),'true')::boolean
          ELSE true END) ORDER BY nodeid),'[]'::jsonb))::text FROM pg_catalog.pg_dist_node);
  END IF;
  IF cmd LIKE 'SELECT (current_user::text = %' AND cmd LIKE '%FROM pg_catalog.pg_dist_node' THEN
    IF host = nullif(current_setting('mock.bad_metadata_host',true),'') THEN RETURN 'false'; END IF;
    RETURN 'true';
  END IF;
  IF cmd LIKE 'SELECT (current_user::text = %' AND cmd LIKE '%pg_prepared_xacts%' THEN
    IF host = nullif(current_setting('mock.prepared_host',true),'') THEN RETURN 'false'; END IF;
    RETURN 'true';
  END IF;
  IF cmd LIKE 'WITH auth AS MATERIALIZED%' THEN
    PERFORM nextval('partdist.citus_admin_calls');
    IF current_setting('mock.admin',true) = 'lost_after_commit' THEN
      RAISE EXCEPTION 'connection lost after registration';
    ELSIF current_setting('mock.admin',true) = 'permission_denied_registered' THEN
      RAISE EXCEPTION 'permission denied for node registration';
    ELSIF current_setting('mock.admin',true) = 'wrong_identity' THEN
      RETURN NULL;
    ELSIF current_setting('mock.admin',true) = 'unexpected_result' THEN
      RETURN '(3,unexpected composite result)';
    ELSIF current_setting('mock.admin',true) = 'mismatched_identity' THEN
      -- Simulate a remote current_user that differs from the outer invoker.
      cmd := replace(cmd, format('u = %L',current_user), format('u = %L','__other_role__'));
      EXECUTE cmd INTO outval;
      PERFORM set_config('shardpg.first_shard_coordinator','on',true);
      RETURN outval;
    ELSIF current_setting('mock.admin',true) = 'execute_fixed_sql' THEN
      -- Exercise the actual generated CTE in this SQL double. Reset the
      -- transaction-local switch because the real call uses another session.
      EXECUTE cmd INTO outval;
      PERFORM set_config('shardpg.first_shard_coordinator','on',true);
      RETURN outval;
    END IF;
    PERFORM pg_catalog.citus_add_node('newworker',5434);
    RETURN '3';
  END IF;
  IF cmd LIKE '%FROM pg_catalog.pg_dist_node' THEN
    IF current_setting('mock.admin',true) IN ('lost_after_commit','unexpected_result','permission_denied_registered') THEN RETURN 'true'; END IF;
    RETURN (SELECT (count(*) FILTER (WHERE nodename='newworker' AND nodeport=5434 AND noderole='primary' AND isactive)=1
                       AND count(*) FILTER (WHERE nodeport=5434)=1)::text FROM pg_catalog.pg_dist_node);
  END IF;
  IF cmd='SELECT partdist.rebuild_shard_identity()' THEN
    PERFORM nextval('partdist.identity_calls');
    IF current_setting('mock.identity_fail',true)='true' THEN RAISE EXCEPTION 'injected identity rebuild failure'; END IF;
    RETURN '0';
  END IF;
  IF cmd LIKE '%pg_raft_cluster_uuid()%' AND cmd LIKE '%to_regprocedure%' THEN RETURN 'true'; END IF;
  IF cmd='SELECT partdist.pg_raft_cluster_uuid()::text' THEN RETURN '12345678-1234-4234-8234-1234567890ab'; END IF;
  IF cmd='SELECT partdist.pg_raft_bootstrap_voters()::text' THEN RETURN '1,2'; END IF;
  IF cmd LIKE '%to_regprocedure%' THEN RETURN coalesce(nullif(current_setting('mock.target_first_shard',true),''),'true'); END IF;
  IF cmd='SELECT partdist.dtx_router_hooks_ready()::text' THEN
    RETURN coalesce(nullif(current_setting('mock.target_hooks',true),''),'true');
  END IF;
  IF cmd='SHOW pg_raft.node_id' THEN RETURN '3'; END IF;
  IF cmd='SHOW pg_raft.raft_enabled' THEN RETURN coalesce(nullif(current_setting('mock.target_raft',true),''),'on'); END IF;
  IF cmd='SHOW max_prepared_transactions' THEN RETURN coalesce(nullif(current_setting('mock.prepared',true),''),'20'); END IF;
  IF cmd LIKE '%pg_partdist.tso_conninfo%' THEN RETURN coalesce(nullif(current_setting('mock.tso',true),''),'true'); END IF;
  IF cmd='SHOW server_version_num' THEN RETURN coalesce(nullif(current_setting('mock.pg_version',true),''),current_setting('server_version_num')); END IF;
  IF cmd LIKE '%extversion%' AND cmd LIKE '%FROM pg_extension%' THEN
    IF nullif(current_setting('mock.extensions',true),'') IS NOT NULL THEN RETURN current_setting('mock.extensions'); END IF;
    RETURN (SELECT string_agg(format('%s:%s',extname,extversion),',' ORDER BY extname)
            FROM pg_extension WHERE extname IN ('citus','pg_partdist','pg_raft'));
  END IF;
  IF cmd LIKE '%FROM pg_extension%' THEN RETURN 'citus,pg_partdist,pg_raft'; END IF;
  IF cmd='SHOW pg_raft.peers' THEN
    SELECT peers INTO outval FROM partdist.mock_peer WHERE node_id=CASE port WHEN 5432 THEN 1 WHEN 5433 THEN 2 ELSE 3 END;
    RETURN outval;
  END IF;
  IF cmd LIKE 'ALTER SYSTEM SET pg_raft.peers%' THEN
    PERFORM nextval('partdist.config_mutations');
    IF port=5432 THEN
      PERFORM set_config('pg_raft.peers','1@master:5432,2@worker1:5433,3@newworker:5434',false);
    END IF;
    UPDATE partdist.mock_peer SET peers='1@master:5432,2@worker1:5433,3@newworker:5434'
      WHERE node_id=CASE port WHEN 5432 THEN 1 WHEN 5433 THEN 2 ELSE 3 END;
    RETURN 'ok';
  END IF;
  IF cmd LIKE '%last_applied FROM partdist.pg_raft_group_status%' THEN RETURN '10'; END IF;
  RETURN 'ok';
END $$;
CREATE FUNCTION partdist.node_exec(n integer,cmd text,strict boolean DEFAULT true)
RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM nextval('partdist.remote_calls');
  IF cmd LIKE '%FROM pg_catalog.pg_prepared_xacts%' THEN RETURN coalesce(nullif(current_setting('mock.transactions',true),''),'0,0'); END IF;
  IF cmd LIKE '%count(*) FROM partdist.raft_group%' THEN RETURN '0'; END IF;
  IF cmd LIKE '%SELECT members::text FROM partdist.raft_group%' THEN RETURN nullif(current_setting('mock.leader_members',true),''); END IF;
  IF cmd LIKE '%OP_PARTITION_SECONDARIES%' THEN RAISE EXCEPTION 'injected control plane unavailable'; END IF;
  IF cmd LIKE '%OP_NODE_STATUS%' THEN
    PERFORM nextval('partdist.raft_proposals');
    INSERT INTO partdist.node_map VALUES (3,'newworker',5434,'active') ON CONFLICT DO NOTHING;
    RETURN '10';
  END IF;
  RETURN 'ok';
END $$;
CREATE FUNCTION partdist.pg_raft_group_status()
RETURNS TABLE(group_id bigint,leader_node_id integer) LANGUAGE sql AS
  $$ SELECT 0::bigint,1 $$;
CREATE FUNCTION partdist.colocated_bucket(text)
RETURNS TABLE(sids bigint[],names text[],colocationid integer,minv integer) LANGUAGE sql AS
  $$ SELECT ARRAY[10::bigint], ARRAY['example_10'::text], 1, 0 $$;
CREATE FUNCTION partdist.group_raft_members(gid bigint,hints integer[])
RETURNS integer[] LANGUAGE sql AS $$ SELECT members FROM partdist.mock_raft WHERE group_id=gid $$;
CREATE FUNCTION partdist.group_change_member(gid bigint,n integer,add_member boolean,
  hints integer[] DEFAULT ARRAY[]::integer[]) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  UPDATE partdist.mock_raft SET members=CASE WHEN add_member THEN array_append(members,n)
    ELSE array_remove(members,n) END WHERE group_id=gid;
END $$;
CREATE FUNCTION partdist.group_leader_now(bigint,integer[]) RETURNS integer LANGUAGE sql AS $$ SELECT 4 $$;
CREATE FUNCTION partdist.pg_raft_group_membership_change_supported(bigint) RETURNS boolean LANGUAGE sql AS
  $$ SELECT coalesce(nullif(current_setting('mock.membership_supported',true),''),'true')::boolean $$;
CREATE FUNCTION partdist.node_replica_ready(integer,bigint,bigint) RETURNS boolean LANGUAGE sql AS $$ SELECT true $$;
CREATE FUNCTION partdist.node_replica_warm(integer,bigint) RETURNS text LANGUAGE sql AS $$ SELECT 'ready'::text $$;
CREATE FUNCTION partdist.node_group_status(integer,bigint,text) RETURNS text LANGUAGE sql AS $$ SELECT '1'::text $$;
CREATE FUNCTION partdist.reprovision_hold_set(bigint[],boolean,text DEFAULT NULL)
RETURNS void LANGUAGE plpgsql AS $$ BEGIN PERFORM nextval('partdist.hold_calls'); RETURN; END $$;
CREATE FUNCTION partdist.move_bucket_primary(bigint[],integer,integer) RETURNS text
LANGUAGE sql AS $$ SELECT 'ready'::text $$;
CREATE FUNCTION partdist.drop_local_replicas(integer,bigint[],text[]) RETURNS text
LANGUAGE plpgsql AS $$ BEGIN PERFORM nextval('partdist.cleanup_calls'); RETURN '0|0|0|0'; END $$;
SELECT set_config('pg_raft.node_id','1',false);
SELECT set_config('pg_raft.coordinator_node_id','1',false);
SELECT set_config('pg_raft.raft_enabled','on',false);
SELECT set_config('pg_raft.peers','1@master:5432,2@worker1:5433',false);
SELECT set_config('shardpg.first_shard_coordinator','on',false);
INSERT INTO partdist.node_map VALUES (1,'master',5432,'active'),(2,'worker1',5433,'active');
INSERT INTO partdist.mock_peer VALUES (1,'1@master:5432,2@worker1:5433'),
  (2,'1@master:5432,2@worker1:5433'),(3,'1@master:5432,2@worker1:5433,3@newworker:5434');
"""


class ScaleSQLContractTests(unittest.TestCase):
    def test_fresh_install_legacy_move_comment_is_complete(self):
        source = SOURCE.read_text()
        marker = 'COMMENT ON FUNCTION shardpg.move_replica(text, integer, integer) IS'
        start = source.index(marker)
        end = source.index('-- BEGIN first_shard_coordinator.sql', start)
        fragment = source[start:end]
        self.assertRegex(fragment,
            r"(?s)^COMMENT ON FUNCTION shardpg\.move_replica\(text, integer, integer\) IS\s*'[^']*';\s*$")

    def test_upgrade_sql_matches_fresh_install_functions(self):
        upgrade = (ROOT / 'pg-partdist-src/sql/scale_operations.sql').read_text()
        for name in ('partdist.assert_citus_node_converged', 'shardpg.add_node', 'shardpg.remove_node_check',
                     'shardpg.remove_node', 'shardpg.move_replica', 'shardpg.move_replica_check',
                     'shardpg.set_node_name', 'partdist.scale_operation_note',
                     'partdist.scale_operation_observe', 'partdist.scale_operation_note_remote',
                     'partdist.replica_physical_status',
                     'partdist.replica_restart_record', 'partdist.replica_restart_observe',
                     'partdist.replica_restart_record_remote',
                     'partdist.scale_operation_change_id',
                     'partdist.scale_operation_change_id_remote', 'partdist.replica_warmup',
                     'partdist.control_proposal_reserve', 'partdist.control_proposal_observe',
                     'partdist.control_proposal_reserve_remote', 'partdist.control_proposal_observe_remote',
                     'partdist.partition_map_unregister'):
            with self.subTest(function=name):
                self.assertEqual(sql_function(name), sql_function(name, upgrade))
        for name in ('shardpg.move_replica', 'shardpg.move_replica_check', 'partdist.replica_physical_status'):
            with self.subTest(function=name, overload=1):
                self.assertEqual(sql_function_at(name, 1), sql_function_at(name, 1, upgrade))

    def test_scale_journal_preserves_confirmed_stage_and_change_id(self):
        source = SOURCE.read_text()
        begin = source.index('-- A coordinator-local journal records management observations only.')
        end = source.index('CREATE OR REPLACE FUNCTION partdist.scale_operation_note(', begin)
        definitions = source[begin:end] + '\n'
        definitions += sql_function('partdist.scale_operation_note') + '\n'
        definitions += sql_function('partdist.scale_operation_observe') + '\n'
        definitions += sql_function('partdist.scale_operation_change_id') + '\n'
        self.run_sql(definitions + r"""
DO $$ DECLARE a uuid; b uuid; c uuid; failed boolean := false; observed jsonb; BEGIN
  PERFORM partdist.scale_operation_note('move:1:0:2:3','move_replica',2,3,
    ARRAY[10::bigint],'intent','confirmed','{}'::jsonb);
  PERFORM partdist.scale_operation_note('move:1:0:2:3','move_replica',2,3,
    ARRAY[10::bigint],'intent','confirmed','{}'::jsonb);
  IF (SELECT count(*) FROM partdist.scale_operation_event WHERE operation_key='move:1:0:2:3') <> 1 THEN
    RAISE EXCEPTION 'exact retry duplicated an intent event';
  END IF;
  PERFORM partdist.scale_operation_note('move:1:0:2:3','move_replica',2,3,
    ARRAY[10::bigint],'target_prepared','unknown','{}'::jsonb);
  PERFORM partdist.scale_operation_note('move:1:0:2:3','move_replica',2,3,
    ARRAY[10::bigint],'target_prepared','unknown','{}'::jsonb);
  IF (SELECT confirmed_stage FROM partdist.scale_operation WHERE operation_key='move:1:0:2:3') <> 'intent' THEN
    RAISE EXCEPTION 'uncertain external result advanced confirmed stage';
  END IF;
  observed := partdist.scale_operation_observe('move:1:0:2:3','move_replica',2,3,
    ARRAY[10::bigint],'target_prepared','unknown','{}'::jsonb);
  IF observed->>'observed_event_id' IS NULL OR observed->>'attempted_stage' <> 'target_prepared' THEN
    RAISE EXCEPTION 'exact readback missed the persisted uncertain event';
  END IF;
  IF partdist.scale_operation_observe('move:1:0:2:3','move_replica',2,3,
       ARRAY[10::bigint],'target_prepared','confirmed','{}'::jsonb) IS NOT NULL THEN
    RAISE EXCEPTION 'readback invented a confirmed event';
  END IF;
  BEGIN
    PERFORM partdist.scale_operation_note('move:1:0:2:3','move_replica',2,3,
      ARRAY[10::bigint],'restart_verified','confirmed','{}'::jsonb);
  EXCEPTION WHEN object_not_in_prerequisite_state THEN failed := true; END;
  IF NOT failed THEN RAISE EXCEPTION 'journal skipped preceding confirmed stages'; END IF;
  failed := false;
  PERFORM partdist.scale_operation_note('move:1:0:2:3','move_replica',2,3,
    ARRAY[10::bigint],'target_prepared','confirmed','{}'::jsonb);
  PERFORM partdist.scale_operation_note('move:1:0:2:3','move_replica',2,3,
    ARRAY[10::bigint],'intent','confirmed','{}'::jsonb);
  IF (SELECT confirmed_stage FROM partdist.scale_operation WHERE operation_key='move:1:0:2:3') <> 'target_prepared' THEN
    RAISE EXCEPTION 'late earlier-stage reply regressed journal';
  END IF;
  IF (SELECT attempts FROM partdist.scale_operation WHERE operation_key='move:1:0:2:3') <> 3 THEN
    RAISE EXCEPTION 'exact retry changed the attempt count';
  END IF;
  a := partdist.scale_operation_change_id('move:1:0:2:3',10,'learner_add');
  b := partdist.scale_operation_change_id('move:1:0:2:3',10,'learner_add');
  c := partdist.scale_operation_change_id('move:1:0:2:3',10,'learner_promote');
  IF a IS NULL OR a <> b OR a = c THEN RAISE EXCEPTION 'change UUID is not stable and action-specific'; END IF;
  BEGIN
    PERFORM partdist.scale_operation_note('move:1:0:2:3','move_replica',2,4,
      ARRAY[10::bigint],'intent','confirmed','{}'::jsonb);
  EXCEPTION WHEN unique_violation THEN failed := true; END;
  IF NOT failed THEN RAISE EXCEPTION 'operation key accepted a different target'; END IF;
  IF (SELECT count(*) FROM partdist.scale_operation_event WHERE operation_key='move:1:0:2:3') <> 3 THEN
    RAISE EXCEPTION 'stage events were duplicated or lost';
  END IF;
END $$;
""")

    def test_restart_record_requires_later_boot_and_same_replica_identity(self):
        self.run_sql(sql_function('partdist.scale_operation_note') + '\n' +
                     sql_function('partdist.replica_restart_record') + '\n' +
                     sql_function('partdist.replica_restart_observe') + r"""
CREATE OR REPLACE FUNCTION partdist.node_exec(n integer, cmd text, strict boolean DEFAULT true)
RETURNS text LANGUAGE sql AS $$ SELECT current_setting('mock.physical_status', true) $$;
CREATE FUNCTION partdist.mock_physical_status(p_boot text, p_generation text DEFAULT '1')
RETURNS jsonb LANGUAGE sql AS $status$
SELECT jsonb_build_object(
  'group_id',10,'node_id',3,'physical_ready',true,
  'postmaster_start_time',p_boot,'cluster_uuid','12345678-1234-4234-8234-1234567890ab',
  'local_oid',1001,'registered_relfilenode',2001,
  'baseline',jsonb_build_object('base_plsn',1,'end_plsn',5,'checkpoint_durable',10),
  'parwal_prefix',jsonb_build_object('verified_through_plsn',10),
  'fileset',jsonb_build_object('live_relations',2),
  'local_incarnation',jsonb_build_object('system_identifier','77',
      'group_generation',p_generation,'local_incarnation','1','request_id','same-request'))
$status$;
DO $$ DECLARE result jsonb; state_code text; BEGIN
  PERFORM partdist.scale_operation_note('restart-test','move_replica',2,3,
    ARRAY[10::bigint],'intent','confirmed','{}'::jsonb);
  PERFORM partdist.scale_operation_note('restart-test','move_replica',2,3,
    ARRAY[10::bigint],'target_prepared','confirmed','{}'::jsonb);
  PERFORM partdist.scale_operation_note('restart-test','move_replica',2,3,
    ARRAY[10::bigint],'baseline_replayed','confirmed','{}'::jsonb);
  PERFORM set_config('mock.physical_status',
    partdist.mock_physical_status('2026-11-02 20:00:00+00')::text,false);
  result := partdist.replica_restart_record('restart-test',10,'pre');
  IF result->>'state' IS DISTINCT FROM 'pre_recorded' THEN
    RAISE EXCEPTION 'pre observation was not recorded';
  END IF;
  state_code := NULL;
  BEGIN PERFORM partdist.replica_restart_record('restart-test',10,'post');
  EXCEPTION WHEN object_not_in_prerequisite_state THEN
    GET STACKED DIAGNOSTICS state_code=RETURNED_SQLSTATE; END;
  IF state_code IS DISTINCT FROM '55000' THEN
    RAISE EXCEPTION 'same postmaster instance was accepted as a restart';
  END IF;
  PERFORM set_config('mock.physical_status',
    partdist.mock_physical_status('2026-11-02 20:01:00+00','2')::text,false);
  state_code := NULL;
  BEGIN PERFORM partdist.replica_restart_record('restart-test',10,'post');
  EXCEPTION WHEN object_not_in_prerequisite_state THEN
    GET STACKED DIAGNOSTICS state_code=RETURNED_SQLSTATE; END;
  IF state_code IS DISTINCT FROM '55000' THEN
    RAISE EXCEPTION 'different group generation was accepted as the same replica';
  END IF;
  PERFORM set_config('mock.physical_status',
    partdist.mock_physical_status('2026-11-02 20:01:00+00')::text,false);
  result := partdist.replica_restart_record('restart-test',10,'post');
  IF result->>'state' IS DISTINCT FROM 'restarted_observed'
     OR result->>'cleanup_eligible' IS DISTINCT FROM 'false' THEN
    RAISE EXCEPTION 'post observation gave an unsafe result: %',result;
  END IF;
  result := partdist.replica_restart_record('restart-test',10,'post');
  IF result->>'readback_only' IS DISTINCT FROM 'true'
     OR (SELECT count(*) FROM partdist.replica_restart_evidence
          WHERE operation_key='restart-test' AND group_id=10) <> 1 THEN
    RAISE EXCEPTION 'post retry created a second proof';
  END IF;
  result := partdist.replica_restart_observe('restart-test',10,'post');
  IF result->>'state' IS DISTINCT FROM 'restarted_observed' THEN
    RAISE EXCEPTION 'durable post observation could not be read back';
  END IF;
END $$;
""")

    def test_physical_status_without_local_identity_is_never_cleanup_proof(self):
        self.run_sql(r"""
CREATE TABLE partdist.shard_identity(
  global_shard_id bigint PRIMARY KEY, local_oid oid, relfilenode oid,
  local_relname text, logical_relid oid);
""" + sql_function_at('partdist.replica_physical_status', 0) +
            sql_function_at('partdist.replica_physical_status', 1) + r"""
DO $$ DECLARE result jsonb; BEGIN
  result := partdist.replica_physical_status(10);
  IF result->>'reason' IS DISTINCT FROM 'local_shard_identity_missing'
     OR result->>'physical_ready' IS DISTINCT FROM 'false'
     OR result->>'cleanup_eligible' IS DISTINCT FROM 'false' THEN
    RAISE EXCEPTION 'missing identity was not fenced: %',result;
  END IF;
END $$;
""")

    def test_move_check_reports_existing_other_shards_without_erasing_them(self):
        source = SOURCE.read_text()
        begin = source.index('-- A coordinator-local journal records management observations only.')
        end = source.index('CREATE OR REPLACE FUNCTION partdist.scale_operation_note(', begin)
        definitions = source[begin:end] + '\n'
        definitions += sql_function_at('shardpg.move_replica_check', 0) + '\n'
        definitions += sql_function_at('shardpg.move_replica_check', 1) + '\n'
        self.run_sql(definitions + r"""
INSERT INTO partdist.node_map VALUES (3,'newworker',5434,'active');
INSERT INTO pg_catalog.pg_dist_node VALUES (3,3,'newworker',5434,'primary',true);
INSERT INTO partdist.partition_map VALUES (10::oid,2,ARRAY[4],1);
CREATE TABLE partdist.shard_identity(global_shard_id bigint);
INSERT INTO partdist.shard_identity VALUES (11);
CREATE TABLE partdist.raft_group(group_id bigint,members integer[]);
CREATE TABLE pg_catalog.pg_dist_shard(shardid bigint,logicalrelid oid);
CREATE FUNCTION pg_catalog.shard_name(oid,bigint) RETURNS text LANGUAGE sql AS
  $$ SELECT CASE WHEN $2=10 THEN 'example_10' ELSE 'existing_11' END $$;
CREATE TABLE existing_11(id integer);
INSERT INTO existing_11 VALUES (7);
CREATE OR REPLACE FUNCTION partdist.node_exec(n integer,cmd text,strict boolean DEFAULT true)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE v text; BEGIN
  BEGIN EXECUTE cmd INTO v; RETURN v;
  EXCEPTION WHEN OTHERS THEN IF strict THEN RAISE; ELSE RETURN NULL; END IF; END;
END $$;
SELECT set_config('pg_raft.max_groups','192',false);
DO $$ DECLARE n integer; d text; BEGIN
  SELECT count(*),max(detail) INTO n,d FROM shardpg.move_replica_check('example_10',5433,5434)
   WHERE check_name='target_other_shards' AND ok;
  IF n <> 1 OR d NOT LIKE '%has 1 other registered shard identities%' THEN
    RAISE EXCEPTION 'target other-shard observation missing: % / %',n,d;
  END IF;
  IF (SELECT count(*) FROM existing_11 WHERE id=7) <> 1 OR
     (SELECT count(*) FROM partdist.shard_identity WHERE global_shard_id=11) <> 1 THEN
    RAISE EXCEPTION 'preflight modified unrelated target shard';
  END IF;
END $$;
""")

    def test_move_exact_endpoints_allow_port_reuse_and_keep_safety_gate(self):
        self.run_sql(r"""
INSERT INTO partdist.node_map VALUES
  (3,'newworker',5434,'active'),(4,'otherworker',5434,'active'),
  (5,'sameportworker',5433,'active');
INSERT INTO pg_catalog.pg_dist_node VALUES (3,3,'newworker',5434,'primary',true);
INSERT INTO pg_catalog.pg_dist_node VALUES (5,5,'sameportworker',5433,'primary',true);
INSERT INTO partdist.partition_map VALUES (10::oid,4,ARRAY[2],1);
INSERT INTO partdist.mock_raft VALUES (10,ARRAY[4,2]);
SELECT set_config('mock.membership_supported','false',false);
DO $$ DECLARE n integer; failed boolean := false; message text; BEGIN
  SELECT count(*) INTO n FROM shardpg.move_replica_check(
      'example_10','worker1',5433,'newworker',5434)
   WHERE check_name IN ('workers','target_citus') AND ok;
  IF n <> 2 THEN RAISE EXCEPTION 'exact endpoint preflight rejected independent port reuse: %',n; END IF;
  SELECT count(*) INTO n FROM shardpg.move_replica_check(
      'example_10','worker1',5433,'otherworker',5434)
   WHERE check_name='target_citus' AND NOT ok;
  IF n <> 1 THEN RAISE EXCEPTION 'target Citus lookup used only the shared port'; END IF;
  SELECT count(*) INTO n FROM shardpg.move_replica_check(
      'example_10','worker1',5433,'sameportworker',5433)
   WHERE check_name IN ('workers','target_citus') AND ok;
  IF n <> 2 THEN RAISE EXCEPTION 'exact endpoint preflight rejected equal ports on distinct hosts: %',n; END IF;
  SELECT count(*) INTO n FROM shardpg.move_replica_check('example_10',5433,5434)
   WHERE check_name='legacy_port_ambiguity' AND NOT ok;
  IF n <> 1 THEN RAISE EXCEPTION 'legacy port-only preflight did not diagnose ambiguity'; END IF;
  BEGIN
    PERFORM * FROM shardpg.move_replica('example_10','worker1',5433,'newworker',5434);
  EXCEPTION WHEN feature_not_supported THEN
    failed := true;
    GET STACKED DIAGNOSTICS message=MESSAGE_TEXT;
  END;
  IF NOT failed OR message NOT LIKE '%safe Raft membership change is not supported%' THEN
    RAISE EXCEPTION 'exact endpoint move bypassed capability gate: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.hold_calls) OR
     (SELECT is_called FROM partdist.cleanup_calls) OR
     (SELECT is_called FROM partdist.raft_proposals) THEN
    RAISE EXCEPTION 'exact endpoint move mutated state despite safety gate';
  END IF;
END $$;
""")

    def test_legacy_cleanup_helper_rejects_before_any_side_effect(self):
        self.run_sql(sql_function('partdist.drop_local_replicas') + r"""
DO $$ DECLARE code text; BEGIN
  BEGIN
    PERFORM partdist.drop_local_replicas(2,ARRAY[10::bigint],ARRAY['example_10']);
  EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE; END;
  IF code IS DISTINCT FROM '0A000' THEN
    RAISE EXCEPTION 'legacy cleanup was not fenced: %',code;
  END IF;
  IF (SELECT is_called FROM partdist.remote_calls) THEN
    RAISE EXCEPTION 'legacy cleanup reached a remote node';
  END IF;
END $$;
""")

    def run_sql(self, cases):
        env = dict(os.environ, LD_LIBRARY_PATH=str(ROOT / 'pg-install/lib'))
        source = SOURCE.read_text()
        journal_start = source.index('-- A coordinator-local journal records management observations only.')
        journal_end = source.index('CREATE OR REPLACE FUNCTION partdist.scale_operation_note(', journal_start)
        journal_tables = source[journal_start:journal_end]
        script = '\n'.join([STUBS, journal_tables, sql_function('partdist.assert_citus_node_converged'),
                            sql_function('shardpg.add_node'),
                            sql_function('shardpg.remove_node_check'),
                            sql_function('shardpg.remove_node'),
                            sql_function_at('shardpg.move_replica_check', 0),
                            sql_function_at('shardpg.move_replica_check', 1),
                            sql_function_at('shardpg.move_replica', 0),
                            sql_function_at('shardpg.move_replica', 1), cases,
                            "SELECT 'SCALE_SQL_OK';"])
        # -j uses a blank line as the interactive delimiter. Keep original
        # newlines: PostgreSQL concatenates adjacent quoted literals only when
        # their separating whitespace contains a newline.
        sql = '\n'.join(line if line.strip() else '--' for line in script.splitlines()) + '\n'
        with tempfile.TemporaryDirectory(prefix='shardpg-scale-sql-') as td:
            init = subprocess.run([str(ROOT/'pg-install/bin/initdb'), '-D', td, '--no-locale', '-A', 'trust'],
                                  env=env, capture_output=True, text=True, timeout=60)
            self.assertEqual(init.returncode, 0, init.stdout + init.stderr)
            run = subprocess.run([str(ROOT/'pg-install/bin/postgres'), '--single', '-j', '-D', td,
                                  '-c', 'allow_system_table_mods=on', 'postgres'], input=sql,
                                 env=env, capture_output=True, text=True, timeout=120)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            self.assertNotRegex(run.stderr, r'\b(ERROR|FATAL|PANIC):', run.stderr[:5000])
            self.assertIn('= "SCALE_SQL_OK"', run.stdout)

    def test_worker_rejected_before_remote_side_effect(self):
        self.run_sql(r"""
UPDATE pg_catalog.pg_dist_local_group SET groupid=2;
SELECT set_config('pg_raft.node_id','2',false);
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed THEN RAISE EXCEPTION 'worker accepted add_node'; END IF;
  IF message NOT LIKE '%coordinator%' THEN RAISE EXCEPTION 'wrong rejection before coordinator gate: %',message; END IF;
  IF (SELECT is_called FROM partdist.remote_calls) THEN
    RAISE EXCEPTION 'worker caused remote operations before rejection';
  END IF;
END $$;
""")

    def test_local_first_shard_disabled_rejected_before_remote_call(self):
        self.run_sql(r"""
SELECT set_config('shardpg.first_shard_coordinator','off',false);
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%first-shard transaction protocol is disabled or incomplete on the coordinator%' THEN
    RAISE EXCEPTION 'local first-shard disabled diagnostic: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.remote_calls) THEN
    RAISE EXCEPTION 'local first-shard disabled but remote calls occurred';
  END IF;
END $$;
""")

    def test_unmapped_control_group_peer_never_triggers_configuration_change(self):
        self.run_sql(r"""
DELETE FROM partdist.node_map WHERE node_id=2;
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%peers and active node_map entries do not match%' THEN
    RAISE EXCEPTION 'missing existing peer was not diagnosed: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.config_mutations) OR
     (SELECT is_called FROM partdist.raft_proposals) THEN
    RAISE EXCEPTION 'membership mutated while a control-group peer was missing';
  END IF;
END $$;
""")

    def test_unbound_transaction_hooks_rejected_before_configuration_changes(self):
        self.run_sql(r"""
DO $$ DECLARE failed boolean; message text; BEGIN
  PERFORM set_config('mock.local_hooks','false',false);
  failed := false;
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%hooks are not bound on the coordinator%' THEN
    RAISE EXCEPTION 'local missing hooks not diagnosed: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.remote_calls) THEN
    RAISE EXCEPTION 'local missing hooks caused remote calls';
  END IF;
  PERFORM set_config('mock.local_hooks','true',false);
  PERFORM set_config('mock.target_hooks','false',false);
  failed := false;
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%hooks are not bound on newworker:5434%' THEN
    RAISE EXCEPTION 'target missing hooks not diagnosed: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.config_mutations) OR
     (SELECT is_called FROM partdist.raft_proposals) THEN
    RAISE EXCEPTION 'membership mutated while target hooks were unbound';
  END IF;
END $$;
""")

    def test_unsupported_control_membership_blocks_add_before_any_configuration_change(self):
        self.run_sql(r"""
SELECT set_config('mock.membership_supported','false',false);
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN feature_not_supported THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%safe control-group membership change is not supported%' THEN
    RAISE EXCEPTION 'unsupported control-group diagnostic: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.config_mutations) OR
     (SELECT is_called FROM partdist.raft_proposals) THEN
    RAISE EXCEPTION 'add changed peers or proposed a node despite unsupported membership';
  END IF;
END $$;
""")

    def test_capability_true_does_not_reactivate_legacy_peer_suffix_add(self):
        self.run_sql(r"""
SELECT set_config('mock.membership_supported','true',false);
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN feature_not_supported THEN
    failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT;
  END;
  IF NOT failed OR message NOT LIKE '%orchestration is not yet safe for membership changes%' THEN
    RAISE EXCEPTION 'legacy add path was not fenced: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.config_mutations) OR
     (SELECT is_called FROM partdist.raft_proposals) OR
     (SELECT is_called FROM partdist.citus_admin_calls) THEN
    RAISE EXCEPTION 'legacy add mutated peers, Raft or Citus after capability changed';
  END IF;
END $$;
""")

    def test_registered_node_absent_from_peers_never_triggers_configuration_change(self):
        self.run_sql(r"""
INSERT INTO partdist.node_map VALUES (4,'unlisted-worker',5435,'active');
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%peers and active node_map entries do not match%' THEN
    RAISE EXCEPTION 'node missing from peers was not diagnosed: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.config_mutations) OR
     (SELECT is_called FROM partdist.raft_proposals) THEN
    RAISE EXCEPTION 'membership mutated with an extra registered node';
  END IF;
END $$;
""")

    def test_target_preconditions_reject_before_configuration_mutation(self):
        self.run_sql(r"""
DO $$ DECLARE test record; message text; failed boolean; BEGIN
  FOR test IN SELECT * FROM (VALUES
    ('mock.target_raft','off','%Raft is not enabled%'),
    ('mock.prepared','0','%prepared transactions are unavailable%'),
    ('mock.prepared','bad','%could not read prepared transaction capacity%'),
    ('mock.tso','false','%TSO connection is not configured%'),
    ('mock.target_first_shard','false','%first-shard transaction protocol is disabled or incomplete on the target%'),
    ('mock.pg_version','150000','%PostgreSQL version mismatch%'),
    ('mock.extensions','citus:other','%extension version mismatch%')
  ) AS cases(setting,value,expected) LOOP
    PERFORM set_config(test.setting,test.value,false);
    failed := false; message := NULL;
    BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
    EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
    IF NOT failed OR message NOT LIKE test.expected THEN
      RAISE EXCEPTION 'wrong diagnostic for %: %',test.setting,message;
    END IF;
    IF (SELECT is_called FROM partdist.config_mutations) OR
       (SELECT is_called FROM partdist.raft_proposals) THEN
      RAISE EXCEPTION 'unsafe changes before rejection for %',test.setting;
    END IF;
    PERFORM set_config(test.setting,'',false);
  END LOOP;
END $$;
""")

    def test_same_port_different_host_is_not_reported_complete(self):
        self.run_sql(r"""
INSERT INTO partdist.node_map VALUES (3,'newworker',5434,'active');
INSERT INTO pg_catalog.pg_dist_node VALUES (2,2,'different-host',5434,'primary',true);
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed THEN RAISE EXCEPTION 'a port collision was incorrectly reported as already joined'; END IF;
  IF message NOT LIKE '%port%already%' THEN RAISE EXCEPTION 'wrong rejection before port check: %',message; END IF;
END $$;
""")

    def test_supported_membership_still_blocks_move_before_side_effects(self):
        self.run_sql(r"""
INSERT INTO partdist.node_map VALUES (3,'newworker',5434,'active'),(4,'worker3',5435,'active');
INSERT INTO pg_catalog.pg_dist_node VALUES (3,3,'newworker',5434,'primary',true);
INSERT INTO partdist.partition_map VALUES (10,4,ARRAY[2],1);
INSERT INTO partdist.mock_raft VALUES (10,ARRAY[4,2]);
SELECT set_config('mock.membership_supported','true',false);
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.move_replica('example_10',5433,5434);
  EXCEPTION WHEN feature_not_supported THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%source cleanup are disabled pending destination durability verification%' THEN
    RAISE EXCEPTION 'missing independent cleanup safety gate: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.hold_calls) OR
     (SELECT is_called FROM partdist.cleanup_calls) OR
     (SELECT is_called FROM partdist.raft_proposals) OR
     (SELECT is_called FROM partdist.remote_calls) OR
     (SELECT members FROM partdist.mock_raft WHERE group_id=10) <> ARRAY[4,2] THEN
    RAISE EXCEPTION 'migration changed state despite cleanup safety gate';
  END IF;
END $$;
""")

    def test_unsupported_membership_blocks_move_before_remote_changes(self):
        self.run_sql(r"""
INSERT INTO partdist.node_map VALUES (3,'newworker',5434,'active'),(4,'worker3',5435,'active');
INSERT INTO pg_catalog.pg_dist_node VALUES (3,3,'newworker',5434,'primary',true);
INSERT INTO partdist.partition_map VALUES (10,4,ARRAY[2],1);
INSERT INTO partdist.mock_raft VALUES (10,ARRAY[4,2]);
SELECT set_config('mock.membership_supported','false',false);
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.move_replica('example_10',5433,5434);
  EXCEPTION WHEN feature_not_supported THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%safe Raft membership change is not supported%' THEN
    RAISE EXCEPTION 'unsupported membership diagnostic: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.hold_calls) OR
     (SELECT is_called FROM partdist.cleanup_calls) OR
     (SELECT is_called FROM partdist.raft_proposals) THEN
    RAISE EXCEPTION 'migration mutated state before the capability gate';
  END IF;
END $$;
""")

    def test_cleanup_retry_blocked_before_hold_and_source_deletion(self):
        self.run_sql(r"""
INSERT INTO partdist.node_map VALUES (3,'newworker',5434,'active'),(4,'worker3',5435,'active');
INSERT INTO pg_catalog.pg_dist_node VALUES (3,3,'newworker',5434,'primary',true);
INSERT INTO partdist.partition_map VALUES (10,4,ARRAY[3],1);
INSERT INTO partdist.mock_raft VALUES (10,ARRAY[4,3]);
DO $$ DECLARE test record; failed boolean; message text; BEGIN
  FOR test IN SELECT * FROM (VALUES ('false'),('true')) AS cases(capability) LOOP
    PERFORM set_config('mock.membership_supported',test.capability,false);
    failed := false; message := NULL;
    BEGIN PERFORM * FROM shardpg.move_replica('example_10',5433,5434);
    EXCEPTION WHEN feature_not_supported THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
    IF NOT failed OR message NOT LIKE '%source cleanup are disabled pending destination durability verification%' THEN
      RAISE EXCEPTION 'cleanup accepted with membership capability %, diagnostic: %',test.capability,message;
    END IF;
    IF (SELECT is_called FROM partdist.hold_calls) OR
       (SELECT is_called FROM partdist.cleanup_calls) OR
       (SELECT is_called FROM partdist.raft_proposals) OR
       (SELECT is_called FROM partdist.remote_calls) OR
       (SELECT members FROM partdist.mock_raft WHERE group_id=10) <> ARRAY[4,3] THEN
      RAISE EXCEPTION 'cleanup retry caused changes despite safety gate';
    END IF;
  END LOOP;
END $$;
""")

    def test_resume_after_peers_were_already_appended_then_idempotent_retry(self):
        self.run_sql(r"""
SELECT set_config('pg_raft.peers','1@master:5432,2@worker1:5433,3@newworker:5434',false);
UPDATE partdist.mock_peer SET peers='1@master:5432,2@worker1:5433,3@newworker:5434';
DO $$ DECLARE steps text[]; before_proposals bigint; after_proposals bigint; BEGIN
  SELECT array_agg(step) INTO steps FROM shardpg.add_node('newworker',5434);
  IF steps IS DISTINCT FROM ARRAY['new node ready','append pg_raft.peers','join control plane','shardpg add worker','done'] THEN
    RAISE EXCEPTION 'partial peers retry did not complete: %',steps;
  END IF;
  IF (SELECT is_called FROM partdist.config_mutations) THEN
    RAISE EXCEPTION 'retry rewrote peers that were already updated';
  END IF;
  SELECT last_value INTO before_proposals FROM partdist.raft_proposals;
  SELECT array_agg(step) INTO steps FROM shardpg.add_node('newworker',5434);
  SELECT last_value INTO after_proposals FROM partdist.raft_proposals;
  IF steps IS DISTINCT FROM ARRAY['done'] OR before_proposals<>after_proposals THEN
    RAISE EXCEPTION 'already joined retry repeated registration: %',steps;
  END IF;
  IF (SELECT last_value FROM partdist.identity_calls) <> 2 OR
     NOT (SELECT is_called FROM partdist.citus_admin_calls) THEN
    RAISE EXCEPTION 'registration was not isolated or identity rebuild was skipped on retry';
  END IF;
END $$;
""")

    def test_lost_citus_reply_stays_unknown_even_when_coordinator_has_row(self):
        self.run_sql(r"""
SELECT set_config('mock.admin','lost_after_commit',false);
DO $$ DECLARE failed boolean := false; message text; detail text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN
    failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT, detail=PG_EXCEPTION_DETAIL;
  END;
  IF NOT failed OR message NOT LIKE '%Citus node registration failed or its outcome is unknown%'
     OR detail NOT LIKE '%coordinator has a matching registration%' THEN
    RAISE EXCEPTION 'lost reply was incorrectly declared successful: % / %',message,detail;
  END IF;
  IF NOT (SELECT is_called FROM partdist.citus_admin_calls) OR
     (SELECT is_called FROM partdist.identity_calls) THEN
    RAISE EXCEPTION 'registration was not attempted or unconfirmed identity rebuild ran';
  END IF;
END $$;
""")

    def test_fixed_management_sql_checks_identity_and_sets_protocol_before_citus(self):
        self.run_sql(r"""
SELECT set_config('mock.admin','execute_fixed_sql',false);
DO $$ DECLARE steps text[]; BEGIN
  SELECT array_agg(step) INTO steps FROM shardpg.add_node('newworker',5434);
  IF steps[array_length(steps,1)] <> 'done' OR NOT (SELECT is_called FROM partdist.citus_actual_calls) THEN
    RAISE EXCEPTION 'fixed management SQL did not execute registration: %',steps;
  END IF;
  IF current_setting('shardpg.first_shard_coordinator') <> 'on' THEN
    RAISE EXCEPTION 'management switch escaped into the outer test session';
  END IF;
END $$;
""")

    def test_fixed_management_sql_refuses_mismatched_remote_role(self):
        self.run_sql(r"""
SELECT set_config('mock.admin','mismatched_identity',false);
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%Citus node registration failed or its outcome is unknown%' THEN
    RAISE EXCEPTION 'mismatched remote identity was not rejected: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.citus_actual_calls) THEN
    RAISE EXCEPTION 'registration ran despite mismatched remote identity';
  END IF;
END $$;
""")

    def test_unexpected_registration_result_never_reports_success(self):
        self.run_sql(r"""
SELECT set_config('mock.admin','unexpected_result',false);
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%Citus node registration failed or its outcome is unknown%' THEN
    RAISE EXCEPTION 'malformed reply was treated as success: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.identity_calls) THEN
    RAISE EXCEPTION 'identity rebuild ran after malformed registration reply';
  END IF;
END $$;
""")

    def test_explicit_registration_permission_error_is_not_hidden_by_existing_row(self):
        self.run_sql(r"""
SELECT set_config('mock.admin','permission_denied_registered',false);
DO $$ DECLARE failed boolean := false; message text; detail text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN
    failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT, detail=PG_EXCEPTION_DETAIL;
  END;
  IF NOT failed OR message NOT LIKE '%Citus node registration failed or its outcome is unknown%'
     OR detail NOT LIKE '%lacks management privileges%' THEN
    RAISE EXCEPTION 'explicit registration denial was hidden: % / %',message,detail;
  END IF;
  IF (SELECT is_called FROM partdist.identity_calls) THEN
    RAISE EXCEPTION 'identity rebuild ran after explicit registration denial';
  END IF;
END $$;
""")

    def test_unconfirmed_registration_is_not_reported_as_success(self):
        self.run_sql(r"""
SELECT set_config('mock.admin','wrong_identity',false);
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%Citus node registration failed or its outcome is unknown%' THEN
    RAISE EXCEPTION 'unconfirmed isolated registration was reported as success: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.identity_calls) THEN
    RAISE EXCEPTION 'target identity rebuild ran before Citus registration was confirmed';
  END IF;
END $$;
""")

    def test_already_registered_retries_identity_rebuild_and_propagates_failure(self):
        self.run_sql(r"""
SELECT set_config('pg_raft.peers','1@master:5432,2@worker1:5433,3@newworker:5434',false);
UPDATE partdist.mock_peer SET peers='1@master:5432,2@worker1:5433,3@newworker:5434';
INSERT INTO partdist.node_map VALUES (3,'newworker',5434,'active');
INSERT INTO pg_catalog.pg_dist_node VALUES (3,3,'newworker',5434,'primary',true);
SELECT set_config('mock.identity_fail','true',false);
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%injected identity rebuild failure%' THEN
    RAISE EXCEPTION 'identity rebuild failure was hidden by already-joined path: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.citus_admin_calls) THEN
    RAISE EXCEPTION 'already joined retry repeated Citus node registration';
  END IF;
END $$;
""")

    def test_metadata_convergence_rejects_unsynced_nodes_prepared_and_snapshot_drift(self):
        self.run_sql(r"""
INSERT INTO partdist.node_map VALUES (3,'newworker',5434,'active');
INSERT INTO pg_catalog.pg_dist_node VALUES (3,3,'newworker',5434,'primary',true);
UPDATE partdist.mock_peer SET peers='1@master:5432,2@worker1:5433,3@newworker:5434';
DO $$ DECLARE test record; failed boolean; message text; BEGIN
  FOR test IN SELECT * FROM (VALUES
    ('mock.metadata_synced','false','%metadata node is inactive or not marked synchronized%'),
    ('mock.prepared_host','worker1','%cannot confirm zero native prepared transactions%'),
    ('mock.bad_metadata_host','worker1','%registration or prepared state is not confirmed on metadata node%'),
    ('mock.snapshot_drift','true','%metadata changed or became unavailable during verification%'),
    ('mock.missing_target_host','worker1','%target Raft node registration has not converged%'),
    ('mock.bad_group_host','worker1','%cannot observe exactly one group-0 state%'),
    ('mock.behind_host','worker1','%group 0 has not applied the target registration%'),
    ('mock.divergent_leader_host','worker1','%group-0 leader reports differ%'),
    ('mock.bad_leader_host','worker1','%group 0 reports an unknown leader%'),
    ('mock.no_group_leader','true','%group 0 has 0 observed leaders%'),
    ('mock.mismatched_leader_host','master','%group-0 leader identity is inconsistent%'),
    ('mock.extra_leader_host','worker1','%group-0 leader identity is inconsistent%')
  ) AS cases(setting,value,expected) LOOP
    PERFORM setval('partdist.metadata_snapshots',1,false);
    PERFORM set_config(test.setting,test.value,false);
    failed := false; message := NULL;
    BEGIN PERFORM partdist.assert_citus_node_converged('newworker',5434,3,
        '1@master:5432,2@worker1:5433,3@newworker:5434',10);
    EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
    IF NOT failed OR message NOT LIKE test.expected THEN
      RAISE EXCEPTION 'metadata check % failed incorrectly: %',test.setting,message;
    END IF;
    PERFORM set_config(test.setting,'',false);
  END LOOP;
END $$;
""")

    def test_registered_retry_does_not_rebuild_before_prepared_drain(self):
        self.run_sql(r"""
SELECT set_config('pg_raft.peers','1@master:5432,2@worker1:5433,3@newworker:5434',false);
UPDATE partdist.mock_peer SET peers='1@master:5432,2@worker1:5433,3@newworker:5434';
INSERT INTO partdist.node_map VALUES (3,'newworker',5434,'active');
INSERT INTO pg_catalog.pg_dist_node VALUES (3,3,'newworker',5434,'primary',true);
SELECT set_config('mock.prepared_host','worker1',false);
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%cannot confirm zero native prepared transactions%' THEN
    RAISE EXCEPTION 'retry failed to block native prepared transaction: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.identity_calls) THEN
    RAISE EXCEPTION 'retry rebuilt target identity before native prepared transactions drained';
  END IF;
END $$;
""")

    def test_new_registration_does_not_rebuild_before_metadata_convergence(self):
        self.run_sql(r"""
SELECT set_config('mock.bad_metadata_host','worker1',false);
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%registration or prepared state is not confirmed on metadata node%' THEN
    RAISE EXCEPTION 'new node ignored metadata inconsistency: %',message;
  END IF;
  IF NOT (SELECT is_called FROM partdist.citus_admin_calls) OR
     (SELECT is_called FROM partdist.identity_calls) THEN
    RAISE EXCEPTION 'registration was not attempted or inconsistent metadata allowed rebuild';
  END IF;
END $$;
""")

    def test_new_registration_requires_all_peers_to_apply_registration_index(self):
        self.run_sql(r"""
SELECT set_config('mock.behind_host','worker1',false);
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%group 0 has not applied the target registration%' THEN
    RAISE EXCEPTION 'lagging group 0 member was ignored: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.identity_calls) THEN
    RAISE EXCEPTION 'target identity rebuild ran before all peers applied the registration';
  END IF;
END $$;
""")

    def test_registered_retry_requires_target_in_every_local_node_map(self):
        self.run_sql(r"""
SELECT set_config('pg_raft.peers','1@master:5432,2@worker1:5433,3@newworker:5434',false);
UPDATE partdist.mock_peer SET peers='1@master:5432,2@worker1:5433,3@newworker:5434';
INSERT INTO partdist.node_map VALUES (3,'newworker',5434,'active');
INSERT INTO pg_catalog.pg_dist_node VALUES (3,3,'newworker',5434,'primary',true);
SELECT set_config('mock.missing_target_host','worker1',false);
DO $$ DECLARE failed boolean := false; message text; BEGIN
  BEGIN PERFORM * FROM shardpg.add_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN failed := true; GET STACKED DIAGNOSTICS message=MESSAGE_TEXT; END;
  IF NOT failed OR message NOT LIKE '%target Raft node registration has not converged%' THEN
    RAISE EXCEPTION 'retry ignored missing remote node_map registration: %',message;
  END IF;
  IF (SELECT is_called FROM partdist.identity_calls) THEN
    RAISE EXCEPTION 'retry rebuilt identity before remote node_map convergence';
  END IF;
END $$;
""")

    def test_remove_preflight_blocks_pending_transactions_and_removal(self):
        self.run_sql(r"""
INSERT INTO partdist.node_map VALUES (3,'newworker',5434,'active');
INSERT INTO pg_catalog.pg_dist_node VALUES (3,3,'newworker',5434,'primary',true);
SELECT set_config('mock.transactions','1,2',false);
DO $$ DECLARE n integer; error_code text; BEGIN
  SELECT count(*) INTO n FROM shardpg.remove_node_check('newworker',5434)
    WHERE check_name LIKE '%transactions' AND NOT ok;
  IF n<>3 THEN RAISE EXCEPTION 'preflight did not reject pending work on all nodes: %',n; END IF;
  IF NOT EXISTS (SELECT FROM shardpg.remove_node_check('newworker',5434)
                 WHERE check_name='control_group_removal_supported' AND NOT ok) THEN
    RAISE EXCEPTION 'unsupported group-0 removal not reported';
  END IF;
  BEGIN PERFORM shardpg.remove_node('newworker',5434);
  EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE; END;
  IF error_code IS DISTINCT FROM '0A000' THEN RAISE EXCEPTION 'unsafe remove result: %',error_code; END IF;
  IF NOT EXISTS (SELECT FROM partdist.node_map WHERE node_id=3) OR
     NOT EXISTS (SELECT FROM pg_catalog.pg_dist_node WHERE nodeid=3) THEN
    RAISE EXCEPTION 'rejected removal modified node registration';
  END IF;
END $$;
""")


if __name__ == '__main__':
    unittest.main(verbosity=2)
