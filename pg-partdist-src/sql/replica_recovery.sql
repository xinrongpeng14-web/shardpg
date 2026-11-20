-- Refresh current recovery evidence without reinstalling unrelated management APIs.
BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.replica_physical_status(p_group_id bigint, p_verify_voters boolean)
RETURNS jsonb LANGUAGE plpgsql VOLATILE
SET search_path = pg_catalog, partdist
SET citus.override_table_visibility=false AS $fn$
DECLARE
    v_identity partdist.shard_identity%ROWTYPE;
    v_node text := current_setting('pg_raft.node_id', true);
    v_cluster text;
    v_rli jsonb;
    v_fileset jsonb;
    v_mapping jsonb;
    v_mapping_ok boolean := false;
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
    v_mapping_error text;
    v_rli_error text;
    v_fileset_error text;
    v_baseline_error text;
    v_replay_error text;
    v_prefix_error text;
    v_copy_error text;
    v_divergence_error text;
    v_recovery jsonb;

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

    -- This verifier requires a fresh autocommit statement. A PL/pgSQL
    -- EXCEPTION block is a subtransaction, even when it made no SQL writes.
    -- Call before diagnostic subtransactions; propagate the real failure.
    IF p_verify_voters THEN
        -- Only the current data leader can obtain the voter proof. It includes
        -- the native local recovery result at the same term and log boundary.
        v_recovery := partdist.pg_raft_group_verify_replicas(p_group_id);
    ELSE
        v_recovery := partdist.pg_raft_group_local_recovery_status(p_group_id);
    END IF;

    BEGIN
        SELECT count(*) = 1 INTO v_catalog_ok
          FROM pg_catalog.pg_dist_shard s
          JOIN pg_catalog.pg_class c ON c.oid = v_identity.local_oid
          JOIN pg_catalog.pg_class logical ON logical.oid=s.logicalrelid
          CROSS JOIN LATERAL (SELECT pg_catalog.parse_ident(
              pg_catalog.shard_name(s.logicalrelid,s.shardid),true) AS parts) name
         WHERE s.shardid = p_group_id AND s.logicalrelid = v_identity.logical_relid
           AND c.relnamespace=logical.relnamespace
           AND c.relname=name.parts[array_length(name.parts,1)]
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
        -- Followers recover through locmap, not the leader-only WAL capture
        -- fileset. Compare every local role/ordinal/locator, then the C proof
        -- below also binds the remote half to committed RDL mapping history.
        v_mapping := partdist.replay_mapping_status(v_identity.local_oid);
        SELECT (SELECT jsonb_agg(jsonb_build_array(role,ord,spc::bigint,db::bigint,relnum::bigint) ORDER BY role,ord)
                  FROM partdist.shard_fileset(v_identity.local_oid::regclass))
               IS NOT DISTINCT FROM
               (SELECT jsonb_agg(jsonb_build_array(role,ord,local_spc,local_db,local_relnum) ORDER BY role,ord)
                  FROM jsonb_to_recordset(v_mapping->'fileset')
                    m(role integer,ord integer,local_spc bigint,local_db bigint,local_relnum bigint))
          INTO v_mapping_ok;
    EXCEPTION WHEN OTHERS THEN
        v_mapping_error := left(SQLERRM,500);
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
        AND v_rli->>'authorization_group_id' IN ('0', p_group_id::text)
        AND v_rli->>'authorization_index' ~ '^[1-9][0-9]*$';
    -- Original placements are authorized by group 0; dynamic replicas by
    -- their committed learner invitation. The C verifier checks the exact
    -- independent receipt/RLI, complete RDL/ParWAL, mapping, replay checkpoint
    -- and current configuration. The SQL identity row is not that proof.
    v_physical_ready := coalesce(v_catalog_ok, false)
        AND coalesce(v_local_identity_ok, false)
        AND coalesce(v_fileset->>'relation_exists' = 'true', false)
        AND ((v_recovery->>'role'='leader'
              AND coalesce(v_fileset->>'persisted_fsync_verified'='true',false)
              AND coalesce(v_fileset->>'persisted_match'='true',false))
             OR (v_recovery->>'role'='follower'
                 AND coalesce(v_mapping->>'state'='present',false)
                 AND coalesce(v_mapping->>'durable_verified'='true',false)
                 AND coalesce(v_mapping_ok,false)
                 AND v_mapping->>'base_plsn'=v_baseline->>'base_plsn'))
        AND v_fileset->>'main_relfilenode' = v_identity.relfilenode::text
        AND coalesce(v_baseline->>'baseline_durable' = 'true', false)
        AND v_copy_broken IS FALSE AND v_divergence_checked AND v_divergence IS NULL
        AND v_checkpoint >= v_end
        AND coalesce(v_prefix->>'verified_through_plsn' = v_checkpoint::text, false)
        AND coalesce(v_recovery->>'local_recovery_verified' = 'true', false)
        AND v_recovery->>'group_id' = p_group_id::text
        AND v_recovery->>'local_node' = v_node
        AND v_recovery->>'cluster_uuid' = v_cluster
        AND (v_recovery->>'physical_plsn')::bigint >= v_checkpoint
        AND (v_recovery->>'role' = 'leader' OR
             (coalesce(v_replay->>'armed' = 'true', false)
              AND coalesce(v_replay->>'state' <> 'failed', false)
              AND v_replay_durable >= v_checkpoint));

    RETURN jsonb_build_object(
        'group_id', p_group_id, 'node_id', v_node, 'cluster_uuid', v_cluster,
        'postmaster_start_time', pg_catalog.pg_postmaster_start_time(),
        'local_oid', v_identity.local_oid, 'registered_relfilenode', v_identity.relfilenode,
        'catalog_identity_ok', coalesce(v_catalog_ok, false),
        'local_incarnation_ok', coalesce(v_local_identity_ok, false),
        'local_copy_broken', v_copy_broken, 'divergence', v_divergence,
        'fileset', v_fileset, 'replay_mapping',v_mapping,'replay_mapping_matches_catalog',v_mapping_ok,
        'baseline', v_baseline, 'parwal_prefix', v_prefix,
        'replay', v_replay, 'local_incarnation', v_rli,
        'physical_ready', coalesce(v_physical_ready, false),
        'baseline_incarnation_verified', coalesce(v_recovery->>'baseline_incarnation_verified' = 'true', false),
        'rdl_config_verified', coalesce(v_recovery->>'rdl_config_verified' = 'true', false),
        'recovery_proof', v_recovery, 'cleanup_eligible', false,
        'errors', jsonb_build_object('catalog', v_catalog_error, 'local_incarnation', v_rli_error,
                                     'fileset', v_fileset_error, 'baseline', v_baseline_error,
                                     'parwal_prefix', v_prefix_error, 'replay', v_replay_error,
                                     'local_copy', v_copy_error, 'divergence', v_divergence_error,
                                     'mapping', v_mapping_error));
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_physical_status(bigint,boolean) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_physical_status(p_group_id bigint)
RETURNS jsonb LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
 SELECT partdist.replica_physical_status(p_group_id,false)
$fn$;
REVOKE ALL ON FUNCTION partdist.replica_physical_status(bigint) FROM PUBLIC;
COMMENT ON FUNCTION partdist.replica_physical_status(bigint) IS
    'Current local physical recovery proof, including the independently durable baseline/incarnation, RDL/ParWAL, configuration and replay boundary. An observation cannot authorize source cleanup or a later membership change.';

COMMIT;
