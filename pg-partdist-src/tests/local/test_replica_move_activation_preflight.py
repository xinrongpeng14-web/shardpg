#!/usr/bin/env python3
"""Exercise real migration SQL ordering in isolated PG; Raft/RPC are fixtures.

This is not a multi-node consensus or fault-safety test.
"""
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
PG_BIN = Path(os.environ.get('SHARDPG_TEST_PG_BIN', '/work/pg-install-r428-isolated/bin'))
switch_sql = (ROOT / 'sql/replica_move_switch.sql').read_text()
cleanup_sql = (ROOT / 'sql/replica_move_cleanup.sql').read_text()
activation_sql = (ROOT / 'sql/table_activation.sql').read_text()
helper = switch_sql[:switch_sql.index('-- Resume the real JOINT/FINAL')]
switch = switch_sql[switch_sql.index('CREATE OR REPLACE FUNCTION shardpg.switch_replica_move'):]
completion = cleanup_sql[cleanup_sql.index('CREATE OR REPLACE FUNCTION partdist.replica_move_completed'):
                         cleanup_sql.index('CREATE OR REPLACE FUNCTION partdist.replica_move_cleanup_evidence')]
cleanup = cleanup_sql[cleanup_sql.index('CREATE OR REPLACE FUNCTION shardpg.cleanup_replica_move'):]
manifest = activation_sql[activation_sql.index('CREATE OR REPLACE FUNCTION partdist.table_activation_manifest'):
                          activation_sql.index('CREATE OR REPLACE FUNCTION partdist.table_activation_request_check')]

SETUP = r'''
CREATE SCHEMA partdist;
CREATE SCHEMA shardpg;
CREATE FUNCTION pg_catalog.citus_is_coordinator() RETURNS boolean LANGUAGE sql AS $$ SELECT true $$;
CREATE TABLE pg_catalog.pg_dist_shard(logicalrelid oid,shardid bigint);
CREATE TABLE partdist.shardpg_onboarding_operation(
 operation_id uuid PRIMARY KEY,table_oid oid,table_schema name,table_name name,table_relfilenode oid,
 cluster_uuid uuid,requested_replicas integer,state text);
CREATE TABLE partdist.shardpg_onboarding_shard(operation_id uuid,shard_id bigint);
CREATE TABLE partdist.table_activation_authorization(
 operation_id uuid PRIMARY KEY,payload jsonb,control_index bigint,control_term bigint,created_at timestamptz DEFAULT now());
CREATE TABLE partdist.scale_operation(operation_key text PRIMARY KEY,operation_kind text,confirmed_stage text,
 shard_ids bigint[],source_node integer,target_node integer);
CREATE TABLE partdist.replica_move_intent(operation_key text,group_id bigint,target_identity jsonb);
CREATE TABLE partdist.scale_operation_change(operation_key text,group_id bigint,change_action text,change_id uuid);
CREATE TABLE partdist.replica_move_completion(operation_key text,group_id bigint,
 source_identity jsonb,target_identity jsonb,receipt jsonb);
CREATE TABLE partdist.test_cleanup_rpc(seq bigint GENERATED ALWAYS AS IDENTITY,stage text);
CREATE TABLE partdist.node_map(node_id integer,hostname text,port integer);
CREATE TABLE partdist.test_state(voters integer[],primary_node integer,secondary_nodes integer[],calls integer);
INSERT INTO partdist.test_state VALUES(ARRAY[1,2],2,ARRAY[1],0);
CREATE TABLE partdist.test_bad_protocol(bad boolean);
INSERT INTO partdist.test_bad_protocol VALUES(false);
CREATE TABLE partdist.test_bad_scram(bad boolean);
CREATE TABLE partdist.test_target_ready(ready boolean);
INSERT INTO partdist.test_target_ready VALUES(false);
INSERT INTO partdist.test_bad_scram VALUES(false);
CREATE FUNCTION partdist.dtx_assert_standalone_add() RETURNS void LANGUAGE sql AS $$ SELECT $$;
CREATE FUNCTION partdist.pg_raft_cluster_uuid() RETURNS text LANGUAGE sql AS $$ SELECT '11111111-1111-4111-8111-111111111111'::text $$;
CREATE FUNCTION partdist.pg_raft_registered_node_identity(integer) RETURNS jsonb LANGUAGE sql AS $$
 SELECT jsonb_build_object('node_id',$1,'incarnation','node-'||$1,'state','active','ledger_commit_index',8) $$;
CREATE FUNCTION partdist.pg_raft_membership_status(bigint) RETURNS jsonb LANGUAGE sql AS $$
 SELECT CASE WHEN $1=0 THEN '{"cluster_uuid":"11111111-1111-4111-8111-111111111111","last_applied":8}'::jsonb
 ELSE '{"role":"leader","phase":"stable","committed_phase":"stable","effective_config_index":7,"effective_change_id":"00000000-0000-0000-0000-000000000000","committed_voters":[1,2]}'::jsonb END $$;
CREATE FUNCTION partdist.group_leader_now(bigint,integer[]) RETURNS integer LANGUAGE sql AS $$ SELECT 2 $$;
CREATE FUNCTION partdist.pg_raft_replication_protocol() RETURNS jsonb LANGUAGE sql AS $$
 SELECT '{"protocol":1,"rdl_data_format":4,"learner_prefix_format":2,"voter_local_recovery_proof":1,"follower_ingress":1,"exact_parwal_callback":1,"foreign_callback":1,"conflict_callback":1,"primary_switch_callback":1,"capture_required":true}'::jsonb $$;
CREATE FUNCTION partdist.pg_partdist_replication_protocol() RETURNS jsonb LANGUAGE sql AS $$
 SELECT '{"api_version":1,"exact_record_scoped_proof":1,"foreign_verifier":1,"durable_conflict_intent":1,"primary_switch_scoped_proof":1,"recovery_demote_scoped_proof":1,"partwal_sql_storage_fence":1,"prepare_capture_version":2,"storage_try_hook_installed":true,"storage_held_hook_installed":true,"capture_hook_required":true,"replicate_hook_required_for_touched":true,"prepare_hook_installed":true,"capture_hook_installed":true,"replicate_hook_installed":true}'::jsonb $$;
CREATE FUNCTION partdist.dtx_router_hooks_ready() RETURNS boolean LANGUAGE sql AS $$ SELECT true $$;
CREATE FUNCTION partdist.worker_create_capabilities() RETURNS jsonb LANGUAGE sql AS $$
 SELECT '{"pg_symbol_present":true,"pg_version":1,"pg_bound":true,"scram_plus_probe_present":true,"scram_plus_probe_version":1,"citus_symbol_present":true,"citus_version":2,"citus_slot_nonnull":true,"citus_consumer_installed":true,"provider_version":2,"provider_callbacks_complete":true,"branch_verifier_present":true,"branch_set_verifier_present":true,"citus_task_provider_present":true,"citus_database_state_provider_present":true,"db_bind_provider_present":true,"recovery_database_provider_present":true,"recovery_fileset_provider_present":true,"current_authorization_proven":false}'::jsonb $$;
CREATE FUNCTION partdist.shard_storage_fence(oid) RETURNS boolean LANGUAGE sql AS $$ SELECT true $$;
CREATE FUNCTION partdist.partwal_conflict_durable_intent(oid) RETURNS jsonb LANGUAGE sql AS $$ SELECT '{}'::jsonb $$;
CREATE FUNCTION partdist.partwal_verify_foreign_and_sync_record(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea) RETURNS bigint LANGUAGE sql AS $$ SELECT $2 $$;
CREATE FUNCTION partdist.partwal_verify_and_sync_record(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea) RETURNS bigint LANGUAGE sql AS $$ SELECT $2 $$;
CREATE FUNCTION partdist.pg_raft_verify_committed_parwal(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea) RETURNS bigint LANGUAGE sql AS $$ SELECT $2 $$;
CREATE FUNCTION partdist.pg_raft_group_cleanup_fence_capability(bigint,bigint,bigint,bigint,timestamptz,boolean) RETURNS jsonb LANGUAGE sql AS $$ SELECT '{}'::jsonb $$;
CREATE FUNCTION partdist.release_activation_fences(oid,uuid) RETURNS boolean LANGUAGE sql AS $$ SELECT true $$;
CREATE FUNCTION partdist.table_activation_local_check(oid,uuid) RETURNS boolean LANGUAGE sql AS $$ SELECT true $$;
CREATE FUNCTION partdist.table_activation_local_record(oid,uuid) RETURNS boolean LANGUAGE sql AS $$ SELECT true $$;
CREATE FUNCTION partdist.replica_physical_status(bigint) RETURNS jsonb LANGUAGE sql AS $$ SELECT '{}'::jsonb $$;
CREATE FUNCTION partdist.replica_physical_status(bigint,boolean) RETURNS jsonb LANGUAGE sql AS $$ SELECT '{}'::jsonb $$;
CREATE FUNCTION partdist.replica_cleanup_lock_target(text,bigint,uuid) RETURNS oid LANGUAGE sql AS $$ SELECT NULL::oid $$;
CREATE FUNCTION partdist.pg_raft_control_replica_route_proof(bigint,text) RETURNS jsonb LANGUAGE sql AS $$ SELECT '{}'::jsonb $$;
CREATE FUNCTION partdist.replica_cleanup_fence_authority(bigint,text,boolean) RETURNS jsonb LANGUAGE sql AS $$ SELECT '{}'::jsonb $$;
CREATE FUNCTION partdist.addr_exec(host text,port integer,cmd text) RETURNS text LANGUAGE plpgsql AS $f$
BEGIN
 IF (host,port)=('coordinator',19109) AND cmd=format(
   'SELECT partdist.replica_cleanup_fence_prepare(%L,1001,%L::uuid)::text',
   'unfinished','33333333-3333-4333-8333-333333333333') THEN
  INSERT INTO partdist.test_cleanup_rpc(stage) VALUES('intent');
  RETURN '{"payload":"original-fence-proof"}';
 END IF;
 RAISE EXCEPTION 'unexpected coordinator RPC: %',cmd;
END $f$;
CREATE FUNCTION partdist.pg_raft_group_cleanup_fence_propose(p_group bigint,p_payload text,p_release boolean)
RETURNS jsonb LANGUAGE plpgsql AS $f$
BEGIN
 IF (p_group,p_payload,p_release) IS DISTINCT FROM (1001::bigint,'original-fence-proof'::text,false) THEN
  RAISE EXCEPTION 'unexpected cleanup fence proposal';
 END IF;
 INSERT INTO partdist.test_cleanup_rpc(stage) VALUES('fence_pending');
 RETURN '{"state":"pending"}'::jsonb;
END $f$;
CREATE FUNCTION partdist.node_exec(p_node integer,p_cmd text,p_strict boolean DEFAULT true)
RETURNS text LANGUAGE plpgsql AS $f$
DECLARE result text;
BEGIN
 IF position('pg_raft_replication_protocol' IN p_cmd)>0 THEN
  EXECUTE p_cmd INTO result;
  IF p_node=3 AND (SELECT bad FROM partdist.test_bad_protocol) THEN
   RETURN jsonb_set(result::jsonb,'{partdist,foreign_verifier}','0'::jsonb)::text;
  END IF;
  IF p_node=3 AND (SELECT bad FROM partdist.test_bad_scram) THEN
   RETURN jsonb_set(result::jsonb,'{worker_create,scram_plus_probe_present}','false'::jsonb)::text;
  END IF;
  RETURN result;
 END IF;
 IF p_node=3 AND p_cmd='SELECT (partdist.node_recovery_ready() AND partdist.demux_is_ready())::text' THEN
  RETURN (SELECT ready::text FROM partdist.test_target_ready);
 END IF;
 IF p_node=2 AND position('pg_raft_membership_status' IN p_cmd)>0 THEN
  EXECUTE p_cmd INTO result; RETURN result;
 END IF;
 IF p_node=2 AND p_cmd=format(
  'SELECT coalesce((SELECT to_jsonb(r)::text FROM partdist.replica_cleanup_receipt r WHERE group_id=1001 AND removal_request=%L::uuid),%L)',
  '33333333-3333-4333-8333-333333333333','null') THEN
  INSERT INTO partdist.test_cleanup_rpc(stage) VALUES('receipt_lookup');
  RETURN 'null';
 END IF;
 IF p_node=2 AND p_cmd='SELECT partdist.pg_raft_group_cleanup_fence_propose(1001,''original-fence-proof'',false)::text' THEN
  EXECUTE p_cmd INTO result; RETURN result;
 END IF;
 IF p_node<>3 OR position('table_activation_authorization' IN p_cmd)=0 THEN
  RAISE EXCEPTION 'unexpected remote RPC on node %: %',p_node,p_cmd;
 END IF;
 EXECUTE p_cmd INTO result; RETURN result;
END $f$;
SET pg_raft.node_id='1'; SET pg_raft.coordinator_node_id='1';
INSERT INTO partdist.node_map VALUES(1,'coordinator',19109);
CREATE TABLE public.legacy_business(k integer);
INSERT INTO pg_catalog.pg_dist_shard VALUES('public.legacy_business'::regclass,1001);
INSERT INTO partdist.scale_operation VALUES
 ('move:1:0:2:3','move_replica','learner_ready',ARRAY[1001]::bigint[],2,3),
 ('unfinished','move_replica','route_committed',ARRAY[1001]::bigint[],2,3),
 ('completed','move_replica','complete',ARRAY[1001]::bigint[],2,3);
INSERT INTO partdist.scale_operation_change VALUES
 ('unfinished',1001,'member_remove','33333333-3333-4333-8333-333333333333'),
 ('completed',1001,'member_remove','44444444-4444-4444-8444-444444444444');
INSERT INTO partdist.replica_move_intent
 VALUES ('completed',1001,partdist.pg_raft_registered_node_identity(3));
INSERT INTO partdist.replica_move_completion VALUES (
 'completed',1001,partdist.pg_raft_registered_node_identity(2)-'ledger_commit_index',
 partdist.pg_raft_registered_node_identity(3)-'ledger_commit_index',
 '{"operation_key":"completed","group_id":1001,"removal_request":"44444444-4444-4444-8444-444444444444"}');

'''
CASES = r'''
DO $f$ DECLARE result record; BEGIN
 SELECT * INTO STRICT result FROM shardpg.switch_replica_move('move:1:0:2:3');
 IF result.step IS DISTINCT FROM 'target_recovery_pending'
    OR result.detail->>'source_cleanup_allowed' IS DISTINCT FROM 'false'
    OR result.detail->>'retry_same_request' IS DISTINCT FROM 'true' THEN
  RAISE EXCEPTION 'switch did not stop at pending target recovery: %',result;
 END IF;
END $f$;
UPDATE partdist.test_target_ready SET ready=true;
DO $f$ DECLARE message text; BEGIN
 BEGIN
  PERFORM * FROM shardpg.switch_replica_move('move:1:0:2:3');
  RAISE EXCEPTION 'legacy migration unexpectedly passed preflight';
 EXCEPTION WHEN object_not_in_prerequisite_state THEN
  GET STACKED DIAGNOSTICS message=MESSAGE_TEXT;
  IF position('lacks an active original onboarding record' in message)=0 THEN
   RAISE EXCEPTION 'unexpected failure: %',message;
  END IF;
 END;
 IF (SELECT voters FROM partdist.test_state)<>ARRAY[1,2]
  OR (SELECT primary_node FROM partdist.test_state)<>2
  OR (SELECT secondary_nodes FROM partdist.test_state)<>ARRAY[1]
  OR (SELECT calls FROM partdist.test_state)<>0 THEN
  RAISE EXCEPTION 'preflight changed members, route or called remote mutation';
 END IF;
END $f$;
-- A pending quorum fence must preserve the source and be retried with
-- the original operation key. Completed retries verify historical receipts.
DO $f$ DECLARE result record; BEGIN
 SELECT * INTO STRICT result FROM shardpg.cleanup_replica_move('unfinished');
 IF result.step IS DISTINCT FROM 'cleanup_fence_pending'
    OR result.detail->>'retry_same_request' IS DISTINCT FROM 'true'
    OR result.detail->>'source_storage_retained' IS DISTINCT FROM 'true'
    OR result.detail->>'operation_key' IS DISTINCT FROM 'unfinished' THEN
   RAISE EXCEPTION 'cleanup did not stop at its pending fence: %',result;
 END IF;
 IF (SELECT array_agg(stage ORDER BY seq) FROM partdist.test_cleanup_rpc)
      IS DISTINCT FROM ARRAY['intent','receipt_lookup','fence_pending'] THEN
   RAISE EXCEPTION 'cleanup used unexpected RPC ordering';
 END IF;
 SELECT * INTO STRICT result FROM shardpg.cleanup_replica_move('completed');
 IF result.step IS DISTINCT FROM 'complete'
    OR result.detail->>'historical_completion' IS DISTINCT FROM 'true'
    OR result.detail->>'source_probe_required' IS DISTINCT FROM 'false'
    OR (SELECT count(*) FROM partdist.test_cleanup_rpc)<>3
    OR (SELECT voters FROM partdist.test_state)<>ARRAY[1,2]
    OR (SELECT primary_node FROM partdist.test_state)<>2
    OR (SELECT secondary_nodes FROM partdist.test_state)<>ARRAY[1]
    OR (SELECT calls FROM partdist.test_state)<>0 THEN
  RAISE EXCEPTION 'pending fence or historical retry changed state';
 END IF;
END $f$;
-- An otherwise matching active table and authorization must not be refused
-- merely because the target data-group membership has not yet been created.
INSERT INTO partdist.shardpg_onboarding_operation
 SELECT '22222222-2222-4222-8222-222222222222'::uuid,c.oid,'public',c.relname,c.relfilenode,
  '11111111-1111-4111-8111-111111111111'::uuid,1,'active'
 FROM pg_class c WHERE c.oid='public.legacy_business'::regclass;
INSERT INTO partdist.shardpg_onboarding_shard VALUES('22222222-2222-4222-8222-222222222222',1001);
INSERT INTO partdist.table_activation_authorization(operation_id,payload,control_index,control_term)
 SELECT operation_id,partdist.table_activation_manifest(operation_id),8,1 FROM partdist.shardpg_onboarding_operation;
CREATE OR REPLACE FUNCTION partdist.worker_create_capabilities() RETURNS jsonb LANGUAGE sql AS $$
 SELECT '{"pg_symbol_present":true,"pg_version":1,"pg_bound":true,"scram_plus_probe_present":true,"scram_plus_probe_version":1,"citus_symbol_present":true,"citus_version":0,"citus_slot_nonnull":false,"citus_consumer_installed":false,"provider_version":0,"provider_callbacks_complete":false,"current_authorization_proven":false}'::jsonb $$;
DO $f$ DECLARE message text; BEGIN
 BEGIN PERFORM partdist.replica_move_activation_preflight(1001,3);
  RAISE EXCEPTION 'missing worker hooks were accepted';
 EXCEPTION WHEN object_not_in_prerequisite_state THEN
  GET STACKED DIAGNOSTICS message=MESSAGE_TEXT;
  IF position('worker creation prerequisites are incomplete' in message)=0 THEN RAISE EXCEPTION 'unexpected failure: %',message; END IF;
 END;
 IF (SELECT voters FROM partdist.test_state)<>ARRAY[1,2] OR (SELECT calls FROM partdist.test_state)<>0 THEN
  RAISE EXCEPTION 'worker preflight changed members or called remote mutation';
 END IF;
END $f$;
CREATE OR REPLACE FUNCTION partdist.worker_create_capabilities() RETURNS jsonb LANGUAGE sql AS $$
 SELECT '{"pg_symbol_present":true,"pg_version":1,"pg_bound":true,"scram_plus_probe_present":true,"scram_plus_probe_version":1,"citus_symbol_present":true,"citus_version":2,"citus_slot_nonnull":true,"citus_consumer_installed":true,"provider_version":2,"provider_callbacks_complete":true,"branch_verifier_present":true,"branch_set_verifier_present":true,"citus_task_provider_present":true,"citus_database_state_provider_present":true,"db_bind_provider_present":true,"recovery_database_provider_present":true,"recovery_fileset_provider_present":true,"current_authorization_proven":false}'::jsonb $$;
CREATE TEMP TABLE test_worker_capabilities AS SELECT partdist.worker_create_capabilities() AS payload;
CREATE OR REPLACE FUNCTION partdist.worker_create_capabilities() RETURNS jsonb LANGUAGE sql AS $$
 SELECT payload FROM pg_temp.test_worker_capabilities $$;
DO $f$ DECLARE message text; missing text; original jsonb; BEGIN
 SELECT payload INTO original FROM pg_temp.test_worker_capabilities;
 FOREACH missing IN ARRAY ARRAY['branch_set_verifier_present','citus_task_provider_present','citus_database_state_provider_present','scram_plus_probe_present'] LOOP
  UPDATE pg_temp.test_worker_capabilities SET payload=original || jsonb_build_object(missing,false);
  BEGIN PERFORM partdist.replica_move_activation_preflight(1001,3);
   RAISE EXCEPTION 'missing worker provider % was accepted',missing;
  EXCEPTION WHEN object_not_in_prerequisite_state THEN
   GET STACKED DIAGNOSTICS message=MESSAGE_TEXT;
   IF position('worker creation prerequisites are incomplete' in message)=0 THEN RAISE EXCEPTION 'unexpected failure: %',message; END IF;
  END;
 END LOOP;
 UPDATE pg_temp.test_worker_capabilities SET payload=original || jsonb_build_object('scram_plus_probe_version',0);
 BEGIN PERFORM partdist.replica_move_activation_preflight(1001,3);
  RAISE EXCEPTION 'old SCRAM-PLUS probe ABI was accepted';
 EXCEPTION WHEN object_not_in_prerequisite_state THEN
  GET STACKED DIAGNOSTICS message=MESSAGE_TEXT;
  IF position('worker creation prerequisites are incomplete' in message)=0 THEN RAISE EXCEPTION 'unexpected failure: %',message; END IF;
 END;
 UPDATE pg_temp.test_worker_capabilities SET payload=original || jsonb_build_object('provider_version',1);
 BEGIN PERFORM partdist.replica_move_activation_preflight(1001,3);
  RAISE EXCEPTION 'old worker provider ABI was accepted';
 EXCEPTION WHEN object_not_in_prerequisite_state THEN
  GET STACKED DIAGNOSTICS message=MESSAGE_TEXT;
  IF position('worker creation prerequisites are incomplete' in message)=0 THEN RAISE EXCEPTION 'unexpected failure: %',message; END IF;
 END;
 UPDATE pg_temp.test_worker_capabilities SET payload=original;
 IF (SELECT voters FROM partdist.test_state)<>ARRAY[1,2] OR (SELECT calls FROM partdist.test_state)<>0 THEN
  RAISE EXCEPTION 'missing worker provider changed members or called remote mutation';
 END IF;
END $f$;
CREATE OR REPLACE FUNCTION partdist.dtx_router_hooks_ready() RETURNS boolean LANGUAGE sql AS $$ SELECT false $$;
DO $f$ DECLARE message text; BEGIN
 BEGIN PERFORM partdist.replica_move_activation_preflight(1001,3);
  RAISE EXCEPTION 'unavailable first-shard coordination was accepted';
 EXCEPTION WHEN object_not_in_prerequisite_state THEN
  GET STACKED DIAGNOSTICS message=MESSAGE_TEXT;
  IF position('first-shard coordination' in message)=0 THEN RAISE EXCEPTION 'unexpected failure: %',message; END IF;
 END;
 IF (SELECT voters FROM partdist.test_state)<>ARRAY[1,2] OR (SELECT calls FROM partdist.test_state)<>0 THEN
  RAISE EXCEPTION 'first-shard preflight changed members or called remote mutation';
 END IF;
END $f$;
CREATE OR REPLACE FUNCTION partdist.dtx_router_hooks_ready() RETURNS boolean LANGUAGE sql AS $$ SELECT true $$;
UPDATE partdist.test_bad_protocol SET bad=true;
DO $f$ DECLARE message text; BEGIN
 BEGIN PERFORM partdist.replica_move_activation_preflight(1001,3);
  RAISE EXCEPTION 'incompatible target protocol was accepted';
 EXCEPTION WHEN object_not_in_prerequisite_state THEN
  GET STACKED DIAGNOSTICS message=MESSAGE_TEXT;
  IF position('node 3 loaded protocol' in message)=0 THEN RAISE EXCEPTION 'unexpected failure: %',message; END IF;
 END;
 IF (SELECT voters FROM partdist.test_state)<>ARRAY[1,2] OR (SELECT calls FROM partdist.test_state)<>0 THEN
  RAISE EXCEPTION 'protocol preflight changed members or called remote mutation';
 END IF;
END $f$;
UPDATE partdist.test_bad_protocol SET bad=false;
UPDATE partdist.test_bad_scram SET bad=true;
DO $f$ DECLARE message text; BEGIN
 BEGIN PERFORM partdist.replica_move_activation_preflight(1001,3);
  RAISE EXCEPTION 'target without SCRAM-PLUS probe was accepted';
 EXCEPTION WHEN object_not_in_prerequisite_state THEN
  GET STACKED DIAGNOSTICS message=MESSAGE_TEXT;
  IF position('node 3 loaded protocol' in message)=0 THEN RAISE EXCEPTION 'unexpected failure: %',message; END IF;
 END;
 IF (SELECT voters FROM partdist.test_state)<>ARRAY[1,2] OR (SELECT calls FROM partdist.test_state)<>0 THEN
  RAISE EXCEPTION 'SCRAM-PLUS preflight changed members or called remote mutation';
 END IF;
END $f$;
UPDATE partdist.test_bad_scram SET bad=false;
SELECT partdist.replica_move_activation_preflight(1001,3);
DROP FUNCTION partdist.release_activation_fences(oid,uuid);
DO $f$ DECLARE message text; BEGIN
 BEGIN PERFORM partdist.replica_move_activation_preflight(1001,3);
  RAISE EXCEPTION 'missing activation interface was accepted';
 EXCEPTION WHEN object_not_in_prerequisite_state THEN
  GET STACKED DIAGNOSTICS message=MESSAGE_TEXT;
  IF position('missing a required activation' in message)=0 THEN RAISE EXCEPTION 'unexpected failure: %',message; END IF;
 END;
END $f$;
SELECT 'MIGRATION_ACTIVATION_PREFLIGHT_OK';
'''

class MigrationPreflightTests(unittest.TestCase):
    def test_old_table_fails_before_membership_and_route_changes(self):
        env = dict(os.environ, LD_LIBRARY_PATH=str(PG_BIN.parent / 'lib'))
        with tempfile.TemporaryDirectory(prefix='shardpg-migration-preflight-') as td:
            init = subprocess.run([str(PG_BIN / 'initdb'), '-D', td, '--no-locale', '-A', 'trust'],
                                  env=env, capture_output=True, text=True, timeout=600)
            self.assertEqual(init.returncode, 0, init.stdout + init.stderr)
            script = '\n'.join((SETUP, manifest, helper, switch, completion, cleanup, CASES))
            script = ' '.join(re.sub(r'--[^\n]*', '', script).splitlines())
            run = subprocess.run([str(PG_BIN / 'postgres'), '--single', '-c', 'allow_system_table_mods=on',
                                  '-D', td, 'postgres'], input=script+'\n', env=env,
                                 capture_output=True, text=True, timeout=600)
            errors = [line for line in run.stderr.splitlines() if re.search(r'\b(ERROR|FATAL|PANIC):', line)]
            self.assertEqual(run.returncode, 0, run.stdout[-3000:] + run.stderr)
            self.assertFalse(errors, '\n'.join(errors) + run.stdout[-3000:])
            self.assertIn('MIGRATION_ACTIVATION_PREFLIGHT_OK', run.stdout)

if __name__ == '__main__':
    unittest.main(verbosity=2)
