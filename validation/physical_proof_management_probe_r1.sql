\set ON_ERROR_STOP on

BEGIN;

SET LOCAL citus.enable_ddl_propagation = off;

CREATE TABLE IF NOT EXISTS partdist.replica_restart_evidence (
    operation_key text NOT NULL REFERENCES partdist.scale_operation(operation_key),
    group_id bigint NOT NULL CHECK (group_id > 0),
    target_node integer NOT NULL CHECK (target_node BETWEEN 1 AND 65534),
    pre_observation jsonb NOT NULL CHECK (jsonb_typeof(pre_observation) = 'object'),
    post_observation jsonb CHECK (post_observation IS NULL OR jsonb_typeof(post_observation) = 'object'),
    state text NOT NULL CHECK (state IN ('pre_recorded', 'restarted_observed')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (operation_key, group_id),
    CHECK ((state = 'pre_recorded' AND post_observation IS NULL) OR
           (state = 'restarted_observed' AND post_observation IS NOT NULL))
);
REVOKE ALL ON partdist.replica_restart_evidence FROM PUBLIC;
COMMENT ON TABLE partdist.replica_restart_evidence IS
    'Coordinator-local pre/post physical observations; a later boot time does not prove a clean stop, baseline-incarnation binding, committed Raft configuration or source-cleanup safety.';

CREATE OR REPLACE FUNCTION partdist.replica_physical_status(p_group_id bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE
SET search_path = pg_catalog, partdist AS $fn$
DECLARE
    v_identity partdist.shard_identity%ROWTYPE;
    v_node text := current_setting('pg_raft.node_id', true);
    v_cluster text;
    v_rli jsonb;
    v_fileset jsonb;
    v_baseline jsonb;
    v_prefix jsonb;
    v_replay jsonb;
    v_checkpoint bigint;
    v_end bigint;
    v_replay_durable bigint;
    v_catalog_ok boolean := false;
    v_local_identity_ok boolean := false;
    v_physical_ready boolean := false;
    v_copy_broken boolean;
    v_divergence text;
    v_divergence_checked boolean := false;
    v_catalog_error text;
    v_rli_error text;
    v_fileset_error text;
    v_baseline_error text;
    v_replay_error text;
    v_prefix_error text;
    v_copy_error text;
    v_divergence_error text;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper) THEN
        RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'replica physical status requires superuser';
    END IF;
    IF p_group_id IS NULL OR p_group_id <= 0 THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'replica physical status requires a positive group ID';
    END IF;
    SELECT * INTO v_identity FROM partdist.shard_identity
     WHERE global_shard_id = p_group_id;
    IF NOT FOUND THEN
        RETURN jsonb_build_object('group_id', p_group_id,
            'node_id', v_node, 'postmaster_start_time', pg_catalog.pg_postmaster_start_time(),
            'physical_ready', false, 'baseline_incarnation_verified', false,
            'rdl_config_verified', false,
            'cleanup_eligible', false, 'reason', 'local_shard_identity_missing');
    END IF;

    BEGIN
        SELECT count(*) = 1 INTO v_catalog_ok
          FROM pg_catalog.pg_dist_shard s
          JOIN pg_catalog.pg_class c ON c.oid = v_identity.local_oid
         WHERE s.shardid = p_group_id AND s.logicalrelid = v_identity.logical_relid
           AND pg_catalog.to_regclass(pg_catalog.shard_name(s.logicalrelid, s.shardid))::oid = c.oid
           AND c.relname = v_identity.local_relname
           AND c.relfilenode = v_identity.relfilenode;
    EXCEPTION WHEN OTHERS THEN
        v_catalog_error := left(SQLERRM, 240);
    END;
    BEGIN
        v_fileset := partdist.shard_fileset_status(v_identity.local_oid);
    EXCEPTION WHEN OTHERS THEN
        v_fileset_error := left(SQLERRM, 240);
    END;
    BEGIN
        v_baseline := partdist.shard_baseline_status(v_identity.local_oid);
        v_checkpoint := (v_baseline->>'checkpoint_durable')::bigint;
        v_end := (v_baseline->>'end_plsn')::bigint;
    EXCEPTION WHEN OTHERS THEN
        v_baseline_error := left(SQLERRM, 240);
        v_checkpoint := NULL;
        v_end := NULL;
    END;
    BEGIN
        v_copy_broken := partdist.shard_local_copy_broken(v_identity.local_oid);
    EXCEPTION WHEN OTHERS THEN
        v_copy_error := left(SQLERRM, 240);
    END;
    BEGIN
        v_divergence := partdist.shard_divergence(v_identity.local_oid);
        v_divergence_checked := true;
    EXCEPTION WHEN OTHERS THEN
        v_divergence_error := left(SQLERRM, 240);
    END;
    BEGIN
        SELECT to_jsonb(s) INTO v_replay FROM partdist.replay_status() s
         WHERE s.shard = v_identity.local_oid;
    EXCEPTION WHEN OTHERS THEN
        v_replay_error := left(SQLERRM, 240);
    END;
    BEGIN
        v_replay_durable := (v_replay->>'durable')::bigint;
    EXCEPTION WHEN OTHERS THEN
        v_replay_durable := NULL;
    END;
    IF v_end IS NOT NULL AND v_end > 0 AND v_checkpoint >= v_end THEN
        BEGIN
            v_prefix := partdist.partwal_verify_prefix_inventory(
                v_identity.local_oid, v_checkpoint);
        EXCEPTION WHEN OTHERS THEN
            v_prefix_error := left(SQLERRM, 240);
        END;
    END IF;

    IF to_regprocedure('partdist.pg_raft_cluster_uuid()') IS NOT NULL THEN
        BEGIN
            EXECUTE 'SELECT partdist.pg_raft_cluster_uuid()::text' INTO v_cluster;
        EXCEPTION WHEN OTHERS THEN
            v_rli_error := left(SQLERRM, 240);
        END;
    END IF;
    IF to_regprocedure('partdist.pg_raft_local_incarnation_status(bigint)') IS NOT NULL THEN
        BEGIN
            EXECUTE 'SELECT partdist.pg_raft_local_incarnation_status($1)'
               INTO v_rli USING p_group_id;
        EXCEPTION WHEN OTHERS THEN
            v_rli_error := left(SQLERRM, 240);
        END;
    END IF;
    v_local_identity_ok := v_node ~ '^[1-9][0-9]*$'
        AND v_rli->>'status' = 'present'
        AND v_rli->>'state' IN ('staging', 'active')
        AND v_rli->>'group_id' = p_group_id::text
        AND v_rli->>'node_id' = v_node
        AND v_rli->>'cluster_uuid' = v_cluster
        AND v_rli->>'group_generation' ~ '^[1-9][0-9]*$'
        AND v_rli->>'local_incarnation' ~ '^[1-9][0-9]*$'
        AND v_rli->>'authorization_group_id' = '0'
        AND v_rli->>'authorization_index' ~ '^[1-9][0-9]*$';
    v_physical_ready := coalesce(v_catalog_ok, false)
        AND coalesce(v_local_identity_ok, false)
        AND coalesce(v_fileset->>'relation_exists' = 'true', false)
        AND coalesce(v_fileset->>'persisted_match' = 'true', false)
        AND v_fileset->>'main_relfilenode' = v_identity.relfilenode::text
        AND coalesce(v_baseline->>'baseline_durable' = 'true', false)
        AND v_copy_broken IS FALSE AND v_divergence_checked AND v_divergence IS NULL
        AND v_checkpoint >= v_end
        AND coalesce(v_prefix->>'verified_through_plsn' = v_checkpoint::text, false)
        AND coalesce(v_replay->>'armed' = 'true', false)
        AND coalesce(v_replay->>'state' <> 'failed', false)
        AND v_replay_durable >= v_checkpoint;

    RETURN jsonb_build_object(
        'group_id', p_group_id, 'node_id', v_node, 'cluster_uuid', v_cluster,
        'postmaster_start_time', pg_catalog.pg_postmaster_start_time(),
        'local_oid', v_identity.local_oid, 'registered_relfilenode', v_identity.relfilenode,
        'catalog_identity_ok', coalesce(v_catalog_ok, false),
        'local_incarnation_ok', coalesce(v_local_identity_ok, false),
        'local_copy_broken', v_copy_broken, 'divergence', v_divergence,
        'fileset', v_fileset, 'baseline', v_baseline, 'parwal_prefix', v_prefix,
        'replay', v_replay, 'local_incarnation', v_rli,
        'physical_ready', coalesce(v_physical_ready, false),
        'baseline_incarnation_verified', false,
        'rdl_config_verified', false, 'cleanup_eligible', false,
        'errors', jsonb_build_object('catalog', v_catalog_error, 'local_incarnation', v_rli_error,
                                     'fileset', v_fileset_error, 'baseline', v_baseline_error,
                                     'parwal_prefix', v_prefix_error, 'replay', v_replay_error,
                                     'local_copy', v_copy_error, 'divergence', v_divergence_error));
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_physical_status(bigint) FROM PUBLIC;


CREATE OR REPLACE FUNCTION partdist.replica_restart_record(
    p_key text, p_group_id bigint, p_phase text)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_op partdist.scale_operation%ROWTYPE;
    v_row partdist.replica_restart_evidence%ROWTYPE;
    v_raw text;
    v_doc jsonb;
    v_before jsonb;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true)
       OR (SELECT count(*) FROM pg_catalog.pg_dist_local_group WHERE groupid = 0) <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '42501',
            MESSAGE = 'restart evidence requires the coordinator superuser';
    END IF;
    IF p_phase IS NULL OR p_phase NOT IN ('pre', 'post') OR p_group_id IS NULL OR p_group_id <= 0
       OR p_key IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid restart evidence identity or phase';
    END IF;
    IF current_setting('fsync') IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'restart evidence requires fsync=on';
    END IF;
    PERFORM pg_catalog.set_config('synchronous_commit', 'on', true);
    SELECT * INTO v_op FROM partdist.scale_operation
     WHERE operation_key = p_key FOR UPDATE;
    IF NOT FOUND OR v_op.operation_kind <> 'move_replica'
       OR p_group_id <> ALL(v_op.shard_ids)
       OR v_op.target_node IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'restart evidence does not match a recorded replica move';
    END IF;
    SELECT * INTO v_row FROM partdist.replica_restart_evidence
     WHERE operation_key = p_key AND group_id = p_group_id FOR UPDATE;
    IF FOUND THEN
        IF v_row.target_node <> v_op.target_node THEN
            RAISE EXCEPTION USING ERRCODE = '23505',
                MESSAGE = 'restart evidence target differs from the operation target';
        END IF;
        IF p_phase = 'pre' OR v_row.state = 'restarted_observed' THEN
            RETURN jsonb_build_object('operation_key', p_key, 'group_id', p_group_id,
                'target_node', v_row.target_node, 'state', v_row.state,
                'pre_boot', v_row.pre_observation->>'postmaster_start_time',
                'post_boot', v_row.post_observation->>'postmaster_start_time',
                'readback_only', true, 'cleanup_eligible', false);
        END IF;
    ELSIF p_phase = 'post' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'restart post-observation has no durable pre-observation',
            HINT = 'Record the target physical status before its controlled stop, then restart it.';
    END IF;
    IF p_phase = 'pre' AND v_op.confirmed_stage NOT IN
       ('baseline_replayed', 'restart_verified', 'learner_ready',
        'membership_committed', 'route_committed', 'source_cleaned', 'complete') THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'baseline replay has not been recorded before restart observation',
            HINT = 'Check the target physical state and record the baseline_replayed phase first; journal state alone is not proof.';
    END IF;
    v_raw := partdist.node_exec(v_op.target_node,
        format('SELECT partdist.replica_physical_status(%s)::text', p_group_id));
    IF v_raw IS NULL OR v_raw = '' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'target physical recovery status is unavailable';
    END IF;
    v_doc := v_raw::jsonb;
    IF v_doc->>'group_id' IS DISTINCT FROM p_group_id::text
       OR v_doc->>'node_id' IS DISTINCT FROM v_op.target_node::text
       OR v_doc->>'physical_ready' IS DISTINCT FROM 'true'
       OR v_doc->>'postmaster_start_time' IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'target physical recovery checks are incomplete',
            DETAIL = left(v_doc::text, 3000),
            HINT = 'Retain the source. Repair the target baseline, identity, fileset, ParWAL prefix or apply checkpoint before retrying.';
    END IF;
    IF p_phase = 'pre' THEN
        INSERT INTO partdist.replica_restart_evidence(
            operation_key, group_id, target_node, pre_observation, state)
        VALUES (p_key, p_group_id, v_op.target_node, v_doc, 'pre_recorded');
        RETURN jsonb_build_object('operation_key', p_key, 'group_id', p_group_id,
            'target_node', v_op.target_node, 'state', 'pre_recorded',
            'pre_boot', v_doc->>'postmaster_start_time',
            'readback_only', false, 'cleanup_eligible', false);
    END IF;
    v_before := v_row.pre_observation;
    IF (v_doc->>'postmaster_start_time')::timestamptz <=
       (v_before->>'postmaster_start_time')::timestamptz
       OR v_doc->>'cluster_uuid' IS DISTINCT FROM v_before->>'cluster_uuid'
       OR v_doc->>'node_id' IS DISTINCT FROM v_before->>'node_id'
       OR v_doc->>'local_oid' IS DISTINCT FROM v_before->>'local_oid'
       OR v_doc->>'registered_relfilenode' IS DISTINCT FROM v_before->>'registered_relfilenode'
       OR v_doc->'baseline'->>'base_plsn' IS DISTINCT FROM v_before->'baseline'->>'base_plsn'
       OR v_doc->'baseline'->>'end_plsn' IS DISTINCT FROM v_before->'baseline'->>'end_plsn'
       OR v_doc->'fileset'->>'live_relations' IS DISTINCT FROM v_before->'fileset'->>'live_relations'
       OR v_doc->'local_incarnation'->>'system_identifier' IS DISTINCT FROM
          v_before->'local_incarnation'->>'system_identifier'
       OR v_doc->'local_incarnation'->>'group_generation' IS DISTINCT FROM
          v_before->'local_incarnation'->>'group_generation'
       OR v_doc->'local_incarnation'->>'local_incarnation' IS DISTINCT FROM
          v_before->'local_incarnation'->>'local_incarnation'
       OR v_doc->'local_incarnation'->>'request_id' IS DISTINCT FROM
          v_before->'local_incarnation'->>'request_id'
       OR (v_doc->'baseline'->>'checkpoint_durable')::bigint <
          (v_before->'baseline'->>'checkpoint_durable')::bigint
       OR (v_doc->'parwal_prefix'->>'verified_through_plsn')::bigint <
          (v_before->'parwal_prefix'->>'verified_through_plsn')::bigint THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'target restart did not preserve the same recoverable replica',
            DETAIL = format('pre boot=%s; current boot=%s; compare identity, baseline and durable cursors',
                            v_before->>'postmaster_start_time', v_doc->>'postmaster_start_time'),
            HINT = 'Retain the source. Inspect both observations and reprovision with a new operation key if the target identity changed.';
    END IF;
    UPDATE partdist.replica_restart_evidence
       SET post_observation = v_doc, state = 'restarted_observed',
           updated_at = clock_timestamp()
     WHERE operation_key = p_key AND group_id = p_group_id;
    RETURN jsonb_build_object('operation_key', p_key, 'group_id', p_group_id,
        'target_node', v_op.target_node, 'state', 'restarted_observed',
        'pre_boot', v_before->>'postmaster_start_time',
        'post_boot', v_doc->>'postmaster_start_time',
        'readback_only', false, 'cleanup_eligible', false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_restart_record(text, bigint, text) FROM PUBLIC;


CREATE OR REPLACE FUNCTION partdist.replica_restart_observe(
    p_key text, p_group_id bigint, p_phase text)
RETURNS jsonb LANGUAGE plpgsql STABLE AS $fn$
DECLARE
    v_row partdist.replica_restart_evidence%ROWTYPE;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true) THEN
        RAISE EXCEPTION USING ERRCODE = '42501',
            MESSAGE = 'restart evidence readback requires the coordinator superuser';
    END IF;
    SELECT * INTO v_row FROM partdist.replica_restart_evidence
     WHERE operation_key = p_key AND group_id = p_group_id;
    IF NOT FOUND OR p_phase IS NULL OR p_phase NOT IN ('pre', 'post')
       OR (p_phase = 'post' AND v_row.post_observation IS NULL) THEN
        RETURN NULL;
    END IF;
    RETURN jsonb_build_object('operation_key', p_key, 'group_id', p_group_id,
        'target_node', v_row.target_node, 'state', v_row.state,
        'pre_boot', v_row.pre_observation->>'postmaster_start_time',
        'post_boot', v_row.post_observation->>'postmaster_start_time',
        'readback_only', true, 'cleanup_eligible', false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_restart_observe(text, bigint, text) FROM PUBLIC;


CREATE OR REPLACE FUNCTION partdist.replica_restart_record_remote(
    p_key text, p_group_id bigint, p_phase text)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_host text;
    v_port integer;
    v_raw text;
    v_write_error text;
    v_read_error text;
BEGIN
    IF NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR p_group_id IS NULL OR p_group_id <= 0
       OR p_phase IS NULL OR p_phase NOT IN ('pre', 'post') THEN
        RAISE EXCEPTION USING ERRCODE = '22023',
            MESSAGE = 'restart evidence requires coordinator and valid group/phase';
    END IF;
    SELECT hostname, port INTO v_host, v_port FROM partdist.node_map
     WHERE node_id = current_setting('pg_raft.coordinator_node_id')::integer AND status = 'active';
    IF v_host IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'cannot find coordinator for restart evidence';
    END IF;
    BEGIN
        v_raw := partdist.addr_exec(v_host, v_port, format(
            'SELECT partdist.replica_restart_record(%L,%s,%L)::text',
            p_key, p_group_id, p_phase));
        IF v_raw IS NOT NULL AND v_raw <> '' THEN
            RETURN v_raw::jsonb;
        END IF;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS v_write_error = MESSAGE_TEXT;
    END;
    BEGIN
        v_raw := partdist.addr_exec(v_host, v_port, format(
            'SELECT partdist.replica_restart_observe(%L,%s,%L)::text',
            p_key, p_group_id, p_phase));
        IF v_raw IS NOT NULL AND v_raw <> '' THEN
            RETURN v_raw::jsonb;
        END IF;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS v_read_error = MESSAGE_TEXT;
    END;
    RAISE EXCEPTION USING ERRCODE = '55000',
        MESSAGE = 'restart evidence result is unknown',
        DETAIL = format('record: %s; exact readback: %s',
                        coalesce(left(v_write_error, 500), 'no result'),
                        coalesce(left(v_read_error, 500), 'no matching committed observation')),
        HINT = 'Preserve the source and target. Retry with the same operation key, group and phase after checking the coordinator evidence row.';
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_restart_record_remote(text, bigint, text) FROM PUBLIC;


COMMIT;


DO $probe$
DECLARE v jsonb; code text;
BEGIN
  v := partdist.replica_physical_status(999999999);
  IF v->>'reason' IS DISTINCT FROM 'local_shard_identity_missing'
     OR v->>'cleanup_eligible' IS DISTINCT FROM 'false' THEN
    RAISE EXCEPTION 'missing identity did not fail closed: %',v;
  END IF;
  IF partdist.replica_restart_observe('physical-proof-missing-20261102-r1',999999999,'post') IS NOT NULL THEN
    RAISE EXCEPTION 'missing post restart record was invented';
  END IF;
  code := NULL;
  BEGIN
    PERFORM partdist.replica_restart_record('physical-proof-missing-20261102-r1',999999999,'pre');
  EXCEPTION WHEN OTHERS THEN
    GET STACKED DIAGNOSTICS code = RETURNED_SQLSTATE;
  END;
  IF code IS DISTINCT FROM '55000' THEN
    RAISE EXCEPTION 'unrecorded move was not refused: %',code;
  END IF;
END
$probe$;
SELECT current_setting('shardpg.first_shard_coordinator') AS vacu_setting,
       current_setting('citus.enable_ddl_propagation') AS ddl_propagation,
       (SELECT count(*) FROM partdist.replica_restart_evidence) AS restart_rows;
