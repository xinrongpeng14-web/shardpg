-- Reinstall the current scaling routines on an existing installation.
-- Run as the extension owner on every node/database used for cluster administration.
BEGIN;
-- This script changes management functions and local metadata schema only.
-- It adds a display-name column and an operation journal; install it separately on
-- each node in a controlled maintenance window; do not propagate DDL through
-- Citus as a shardless distributed transaction. Neither ShardPG business
-- transaction setting changes. LOCAL restores this Citus setting on COMMIT or
-- ROLLBACK; a cluster-wide upgrade is still not atomic across nodes.
SET LOCAL citus.enable_ddl_propagation = off;

-- Protect CREATE TABLE ... SHARD KEY on existing installations too.  The
-- creation hook checks this before committing Citus placement metadata.
-- Keep version 0 until its full trusted-genesis/learner SQL implementation is
-- installed and verified; merely adding a Raft function does not raise it.
CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_protocol_version()
RETURNS integer LANGUAGE sql STABLE AS $$ SELECT 0 $$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_protocol_version() FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.shard_baseline_pending(p_shard oid)
RETURNS boolean LANGUAGE c STRICT VOLATILE
AS '$libdir/pg_partdist', 'pg_partdist_shard_baseline_pending';
CREATE OR REPLACE FUNCTION partdist.shard_local_copy_broken(p_shard oid)
RETURNS boolean LANGUAGE sql VOLATILE AS $fn$
    SELECT partdist.shard_baseline_pending(p_shard)
        OR EXISTS (SELECT 1 FROM pg_catalog.pg_index i
                    WHERE i.indrelid = p_shard
                      AND pg_catalog.pg_relation_size(i.indexrelid) = 0)
$fn$;

CREATE OR REPLACE FUNCTION partdist.shard_baseline_status(p_shard oid)
RETURNS jsonb LANGUAGE c STRICT VOLATILE
AS '$libdir/pg_partdist', 'pg_partdist_shard_baseline_status';
COMMENT ON FUNCTION partdist.shard_baseline_status(oid) IS
    'Local durable physical-baseline marker and replay-checkpoint correspondence; not a membership or cleanup proof.';

CREATE OR REPLACE FUNCTION partdist.shard_fileset_status(p_shard oid)
RETURNS jsonb LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist', 'pg_partdist_shard_fileset_status';
REVOKE ALL ON FUNCTION partdist.shard_fileset_status(oid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.shard_fileset_status(oid) IS
    'Compare the current local relation fileset to the durable fileset used after restart; not a Raft or cleanup proof.';

-- Local, read-only recovery evidence for one global shard. The independent
-- Citus shard catalog, local identity row and on-disk fileset must all name
-- the same physical relation. A complete baseline, durable apply checkpoint
-- and uncompacted ParWAL prefix are checked together. The Raft RDL/config
-- side still needs a separate durable API, so this can never authorize source
-- deletion by itself.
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
        AND coalesce(v_fileset->>'persisted_fsync_verified' = 'true', false)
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
COMMENT ON FUNCTION partdist.replica_physical_status(bigint) IS
    'Local physical checks only. The baseline marker is not yet bound to group incarnation, and RDL/config correspondence and source cleanup require separate proof.';

CREATE OR REPLACE FUNCTION partdist.replica_warmup(p_gid bigint, p_timeout_ms integer DEFAULT 5000)
RETURNS text LANGUAGE plpgsql AS $fn$
DECLARE
    loc   oid;
    ok    boolean;
    app   bigint;
    bound bigint;
BEGIN
    loc := partdist.local_partition_for_shard(p_gid);
    IF loc IS NULL THEN
        RETURN 'no_local_shard';
    END IF;
    SELECT armed AND state <> 'failed', applied INTO ok, app FROM partdist.replay_status() WHERE shard = loc;
    IF NOT coalesce(ok, false) THEN
        RETURN 'replica_not_armed';
    END IF;
    IF partdist.shard_divergence(loc) IS NOT NULL THEN
        RETURN 'diverged';
    END IF;
    bound := partdist.pg_raft_group_committed_plsn(p_gid);
    IF coalesce(bound, 0) > coalesce(app, 0)
       OR partdist.shard_baseline_pending(loc) THEN
        BEGIN
            PERFORM partdist.replay_catchup(loc::regclass, bound, p_timeout_ms);
        EXCEPTION WHEN OTHERS THEN
            RETURN 'replaying: ' || left(SQLERRM, 160);
        END;
    END IF;
    IF partdist.shard_baseline_pending(loc) THEN
        RETURN 'baseline_pending';
    END IF;
    IF (partdist.shard_baseline_status(loc)->>'baseline_durable') IS DISTINCT FROM 'true' THEN
        RETURN 'baseline_not_durable';
    END IF;
    IF partdist.shard_local_copy_broken(loc) THEN
        RETURN 'copy_broken';
    END IF;
    RETURN 'ready';
END $fn$;

CREATE OR REPLACE FUNCTION partdist.dtx_assert_standalone_add() RETURNS void
AS '$libdir/pg_partdist', 'partdist_dtx_assert_standalone_add' LANGUAGE c VOLATILE;
REVOKE ALL ON FUNCTION partdist.dtx_assert_standalone_add() FROM PUBLIC;

ALTER TABLE partdist.node_map
    ADD COLUMN IF NOT EXISTS display_name text
    CHECK (display_name ~ '^[A-Za-z][A-Za-z0-9_.-]{0,62}$');
CREATE UNIQUE INDEX IF NOT EXISTS node_map_display_name_uq
    ON partdist.node_map(display_name) WHERE display_name IS NOT NULL;
CREATE OR REPLACE FUNCTION shardpg.node_name(p_node_id integer)
RETURNS text LANGUAGE sql STABLE PARALLEL SAFE AS
$$ SELECT coalesce((SELECT display_name FROM partdist.node_map WHERE node_id = p_node_id),
                  CASE WHEN p_node_id = 1 THEN 'master' ELSE 'worker' || (p_node_id - 1) END) $$;

-- A coordinator-local journal records management observations only. Its rows
-- are never evidence for member promotion, routing or destructive cleanup;
-- those decisions must be rechecked against Raft and the target replica.
CREATE TABLE IF NOT EXISTS partdist.scale_operation (
    operation_key text PRIMARY KEY,
    operation_kind text NOT NULL CHECK (operation_kind IN ('add_node', 'move_replica', 'remove_node')),
    source_node integer,
    target_node integer NOT NULL,
    shard_ids bigint[] NOT NULL DEFAULT '{}',
    confirmed_stage text NOT NULL DEFAULT 'none',
    attempted_stage text NOT NULL,
    outcome text NOT NULL CHECK (outcome IN ('confirmed', 'unknown', 'failed')),
    evidence jsonb NOT NULL DEFAULT '{}'::jsonb,
    attempts integer NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (length(operation_key) BETWEEN 1 AND 256),
    CHECK (target_node BETWEEN 1 AND 65534),
    CHECK (source_node IS NULL OR source_node BETWEEN 1 AND 65534),
    CHECK (jsonb_typeof(evidence) = 'object')
);
REVOKE ALL ON partdist.scale_operation FROM PUBLIC;
COMMENT ON TABLE partdist.scale_operation IS
    'Coordinator-local management observations. A recorded stage never authorizes membership, routing or source cleanup without fresh Raft and replica evidence.';

CREATE TABLE IF NOT EXISTS partdist.scale_operation_event (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    operation_key text NOT NULL REFERENCES partdist.scale_operation(operation_key),
    attempted_stage text NOT NULL,
    outcome text NOT NULL,
    evidence jsonb NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS scale_operation_event_key_idx
    ON partdist.scale_operation_event(operation_key, event_id);
REVOKE ALL ON partdist.scale_operation_event FROM PUBLIC;

-- Every external Raft reconfiguration step gets a stable UUID before the
-- request is sent. A lost reply must reuse this UUID and query live status.
CREATE TABLE IF NOT EXISTS partdist.scale_operation_change (
    operation_key text NOT NULL REFERENCES partdist.scale_operation(operation_key),
    group_id bigint NOT NULL,
    change_action text NOT NULL,
    change_id uuid NOT NULL DEFAULT pg_catalog.gen_random_uuid(),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (operation_key, group_id, change_action),
    UNIQUE (change_id),
    CHECK (change_action IN ('learner_add', 'learner_promote', 'member_remove'))
);
REVOKE ALL ON partdist.scale_operation_change FROM PUBLIC;

-- A pre/post observation is durably recorded on the coordinator before an
-- operator stops the target and after it returns. It records matching local
-- observations under a later postmaster instance. Clean-stop evidence,
-- baseline-incarnation binding and data-group RDL/config remain separate.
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

CREATE OR REPLACE FUNCTION partdist.scale_operation_note(
    p_key text, p_kind text, p_source integer, p_target integer,
    p_shards bigint[], p_stage text, p_outcome text, p_evidence jsonb DEFAULT '{}'::jsonb)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_stages text[];
    v_next_rank integer;
    v_old_rank integer;
    v_old partdist.scale_operation%ROWTYPE;
    v_row partdist.scale_operation%ROWTYPE;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true)
       OR (SELECT count(*) FROM pg_catalog.pg_dist_local_group WHERE groupid = 0) <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '42501',
            MESSAGE = 'scale operation notes require the coordinator superuser';
    END IF;
    IF p_key IS NULL OR length(p_key) NOT BETWEEN 1 AND 256
       OR p_kind NOT IN ('add_node', 'move_replica', 'remove_node')
       OR p_target IS NULL OR p_target NOT BETWEEN 1 AND 65534
       OR p_source IS NOT NULL AND p_source NOT BETWEEN 1 AND 65534
       OR p_shards IS NULL OR array_position(p_shards, NULL) IS NOT NULL
       OR p_outcome NOT IN ('confirmed', 'unknown', 'failed')
       OR p_evidence IS NULL OR jsonb_typeof(p_evidence) <> 'object'
       OR octet_length(p_evidence::text) > 4096 THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid scale operation note';
    END IF;
    v_stages := CASE p_kind
        WHEN 'add_node' THEN ARRAY['intent', 'address_registered', 'learner_ready',
                                   'membership_committed', 'citus_registered', 'complete']
        WHEN 'move_replica' THEN ARRAY['intent', 'target_prepared', 'baseline_replayed',
                                        'restart_verified', 'learner_ready', 'membership_committed',
                                        'route_committed', 'source_cleaned', 'complete']
        ELSE ARRAY['intent', 'drained', 'membership_committed', 'citus_removed', 'complete'] END;
    v_next_rank := array_position(v_stages, p_stage);
    IF v_next_rank IS NULL OR (p_kind = 'move_replica' AND
         (p_source IS NULL OR p_source = p_target OR cardinality(p_shards) = 0))
       OR (p_kind <> 'move_replica' AND cardinality(p_shards) <> 0) THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid operation stage or identity';
    END IF;
    IF current_setting('fsync') IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'scale management journal requires fsync=on';
    END IF;
    -- Remote callers use an independent connection. Its commit must flush
    -- this coordinator-local journal before a reply can be treated as durable.
    PERFORM pg_catalog.set_config('synchronous_commit', 'on', true);
    INSERT INTO partdist.scale_operation(operation_key, operation_kind, source_node,
                                         target_node, shard_ids, attempted_stage, outcome, evidence)
    VALUES (p_key, p_kind, p_source, p_target, p_shards, p_stage, p_outcome, p_evidence)
    ON CONFLICT (operation_key) DO NOTHING;
    SELECT * INTO v_old FROM partdist.scale_operation WHERE operation_key = p_key FOR UPDATE;
    IF v_old.operation_kind IS DISTINCT FROM p_kind
       OR v_old.source_node IS DISTINCT FROM p_source
       OR v_old.target_node IS DISTINCT FROM p_target
       OR v_old.shard_ids IS DISTINCT FROM p_shards THEN
        RAISE EXCEPTION USING ERRCODE = '23505',
            MESSAGE = 'scale operation key already belongs to a different operation';
    END IF;
    -- The phase/outcome/evidence tuple is the idempotency key for an
    -- observation. A lost reply may be retried after a later observation;
    -- never append the same event again or overwrite the newer status.
    IF EXISTS (SELECT 1 FROM partdist.scale_operation_event
                WHERE operation_key = p_key AND attempted_stage = p_stage
                  AND outcome = p_outcome AND evidence = p_evidence) THEN
        v_row := v_old;
    ELSE
        v_old_rank := coalesce(array_position(v_stages, v_old.confirmed_stage), 0);
        IF p_outcome = 'confirmed' AND v_next_rank > v_old_rank + 1 THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot confirm scale stage %s before the preceding stages', p_stage),
                DETAIL = format('highest confirmed stage is %s', v_old.confirmed_stage),
                HINT = 'Recheck live cluster state and record each missing stage in order; a journal row is not migration proof.';
        END IF;
        -- A late reply may describe an earlier phase. Never regress the
        -- highest confirmed phase or turn an uncertain result into success.
        UPDATE partdist.scale_operation
           SET confirmed_stage = CASE WHEN p_outcome = 'confirmed' AND v_next_rank > v_old_rank
                                      THEN p_stage ELSE v_old.confirmed_stage END,
               attempted_stage = p_stage, outcome = p_outcome, evidence = p_evidence,
               attempts = v_old.attempts + CASE WHEN v_old.attempted_stage = p_stage
                                                  AND v_old.outcome = p_outcome
                                                  AND v_old.evidence = p_evidence THEN 0 ELSE 1 END,
               updated_at = clock_timestamp()
         WHERE operation_key = p_key RETURNING * INTO v_row;
        INSERT INTO partdist.scale_operation_event(operation_key, attempted_stage, outcome, evidence)
        VALUES (p_key, p_stage, p_outcome, p_evidence);
    END IF;
    RETURN jsonb_build_object('operation_key', v_row.operation_key,
                              'confirmed_stage', v_row.confirmed_stage,
                              'attempted_stage', v_row.attempted_stage,
                              'outcome', v_row.outcome, 'attempts', v_row.attempts);
END $fn$;
REVOKE ALL ON FUNCTION partdist.scale_operation_note(text, text, integer, integer, bigint[], text, text, jsonb) FROM PUBLIC;

-- The remote wrapper calls this on a fresh connection to read back an exact
-- committed observation after a lost reply. A direct call in an open
-- transaction may still see that transaction's uncommitted rows. This never
-- proves a Raft transition, target restart, route or cleanup eligibility.
CREATE OR REPLACE FUNCTION partdist.scale_operation_observe(
    p_key text, p_kind text, p_source integer, p_target integer,
    p_shards bigint[], p_stage text, p_outcome text, p_evidence jsonb DEFAULT '{}'::jsonb)
RETURNS jsonb LANGUAGE plpgsql STABLE AS $fn$
DECLARE
    v_row partdist.scale_operation%ROWTYPE;
    v_event_id bigint;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true)
       OR (SELECT count(*) FROM pg_catalog.pg_dist_local_group WHERE groupid = 0) <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '42501',
            MESSAGE = 'scale operation observations require the coordinator superuser';
    END IF;
    SELECT * INTO v_row FROM partdist.scale_operation WHERE operation_key = p_key;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    IF v_row.operation_kind IS DISTINCT FROM p_kind
       OR v_row.source_node IS DISTINCT FROM p_source
       OR v_row.target_node IS DISTINCT FROM p_target
       OR v_row.shard_ids IS DISTINCT FROM p_shards THEN
        RAISE EXCEPTION USING ERRCODE = '23505',
            MESSAGE = 'scale operation key already belongs to a different operation';
    END IF;
    SELECT max(event_id) INTO v_event_id FROM partdist.scale_operation_event
     WHERE operation_key = p_key AND attempted_stage = p_stage
       AND outcome = p_outcome AND evidence = p_evidence;
    IF v_event_id IS NULL THEN
        RETURN NULL;
    END IF;
    RETURN jsonb_build_object('operation_key', v_row.operation_key,
                              'confirmed_stage', v_row.confirmed_stage,
                              'attempted_stage', v_row.attempted_stage,
                              'outcome', v_row.outcome, 'attempts', v_row.attempts,
                              'observed_event_id', v_event_id);
END $fn$;
REVOKE ALL ON FUNCTION partdist.scale_operation_observe(text, text, integer, integer, bigint[], text, text, jsonb) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.scale_operation_note_remote(
    p_key text, p_kind text, p_source integer, p_target integer,
    p_shards bigint[], p_stage text, p_outcome text, p_evidence jsonb DEFAULT '{}'::jsonb)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_host text;
    v_port integer;
    v_raw text;
    v_write_error text;
    v_read_error text;
BEGIN
    IF NOT coalesce(pg_catalog.citus_is_coordinator(), false) THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'scale management journal requires the Citus coordinator';
    END IF;
    IF p_target IS NULL OR p_target NOT BETWEEN 1 AND 65534 THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid target node for scale operation note';
    END IF;
    SELECT hostname, port INTO v_host, v_port FROM partdist.node_map
     WHERE node_id = current_setting('pg_raft.coordinator_node_id')::integer AND status = 'active';
    IF v_host IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'cannot find active coordinator address for scale management journal';
    END IF;
    -- This separate connection commits only a short coordinator-local
    -- management row. It never carries user data, ParWAL or a Citus mutation.
    BEGIN
        v_raw := partdist.addr_exec(v_host, v_port, format(
            'SELECT partdist.scale_operation_note(%L,%L,%s,%s,%L::bigint[],%L,%L,%L::jsonb)::text',
            p_key, p_kind, coalesce(p_source::text, 'NULL'), p_target,
            p_shards, p_stage, p_outcome, p_evidence::text));
        IF v_raw IS NOT NULL AND v_raw <> '' THEN
            RETURN v_raw::jsonb;
        END IF;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS v_write_error = MESSAGE_TEXT;
        v_raw := NULL;
    END;
    -- The first connection may have committed even when its reply vanished.
    -- An exact readback is safe; a second note could otherwise overwrite a
    -- later phase or make the caller mistake an unresolved write for failure.
    BEGIN
        v_raw := partdist.addr_exec(v_host, v_port, format(
            'SELECT partdist.scale_operation_observe(%L,%L,%s,%s,%L::bigint[],%L,%L,%L::jsonb)::text',
            p_key, p_kind, coalesce(p_source::text, 'NULL'), p_target,
            p_shards, p_stage, p_outcome, p_evidence::text));
        IF v_raw IS NOT NULL AND v_raw <> '' THEN
            RETURN v_raw::jsonb;
        END IF;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS v_read_error = MESSAGE_TEXT;
        v_raw := NULL;
    END;
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'scale management journal reply is unknown',
        DETAIL = format('write: %s; exact readback: %s',
                        coalesce(left(v_write_error, 500), 'no result'),
                        coalesce(left(v_read_error, 500), 'no matching committed event')),
        HINT = 'The write may have committed. Inspect the coordinator journal and live cluster state, then retry the same operation key and stage.';
END $fn$;
REVOKE ALL ON FUNCTION partdist.scale_operation_note_remote(text, text, integer, integer, bigint[], text, text, jsonb) FROM PUBLIC;

-- A separate coordinator connection makes this physical observation survive
-- rollback of the management caller. Both phases are keyed identically, so a
-- lost reply can be read back without repeating a physical operation.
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

CREATE OR REPLACE FUNCTION partdist.scale_operation_change_id(
    p_key text, p_group bigint, p_action text)
RETURNS uuid LANGUAGE plpgsql AS $fn$
DECLARE
    v_op partdist.scale_operation%ROWTYPE;
    v_id uuid;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true) THEN
        RAISE EXCEPTION USING ERRCODE = '42501',
            MESSAGE = 'scale change IDs require the coordinator superuser';
    END IF;
    SELECT * INTO v_op FROM partdist.scale_operation WHERE operation_key = p_key;
    IF v_op.operation_key IS NULL OR p_group IS NULL OR p_group < 0
       OR p_action NOT IN ('learner_add', 'learner_promote', 'member_remove')
       OR (v_op.operation_kind = 'move_replica' AND p_group <> ALL(v_op.shard_ids))
       OR (v_op.operation_kind <> 'move_replica' AND p_group <> 0) THEN
        RAISE EXCEPTION USING ERRCODE = '22023',
            MESSAGE = 'change ID does not match an existing scale operation and group';
    END IF;
    IF current_setting('fsync') IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'scale change ID journal requires fsync=on';
    END IF;
    PERFORM pg_catalog.set_config('synchronous_commit', 'on', true);
    INSERT INTO partdist.scale_operation_change(operation_key, group_id, change_action)
    VALUES (p_key, p_group, p_action) ON CONFLICT DO NOTHING;
    SELECT change_id INTO v_id FROM partdist.scale_operation_change
     WHERE operation_key = p_key AND group_id = p_group AND change_action = p_action;
    RETURN v_id;
END $fn$;
REVOKE ALL ON FUNCTION partdist.scale_operation_change_id(text, bigint, text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.scale_operation_change_id_remote(
    p_key text, p_group bigint, p_action text)
RETURNS uuid LANGUAGE plpgsql AS $fn$
DECLARE
    v_host text;
    v_port integer;
    v_raw text;
BEGIN
    IF NOT coalesce(pg_catalog.citus_is_coordinator(), false) THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'scale change IDs require the Citus coordinator';
    END IF;
    IF p_group IS NULL OR p_group < 0 THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid group for scale change ID';
    END IF;
    SELECT hostname, port INTO v_host, v_port FROM partdist.node_map
     WHERE node_id = current_setting('pg_raft.coordinator_node_id')::integer AND status = 'active';
    IF v_host IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'cannot find coordinator for scale change ID';
    END IF;
    v_raw := partdist.addr_exec(v_host, v_port, format(
        'SELECT partdist.scale_operation_change_id(%L,%s,%L)::text', p_key, p_group, p_action));
    IF v_raw IS NULL OR v_raw = '' THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'scale change ID reply is unknown',
            HINT = 'Retry with the same operation key and group; the coordinator will return the same UUID.';
    END IF;
    RETURN v_raw::uuid;
END $fn$;
REVOKE ALL ON FUNCTION partdist.scale_operation_change_id_remote(text, bigint, text) FROM PUBLIC;

-- A control proposal has an independently committed coordinator-local intent
-- before it is sent.  The intent is deliberately not a Raft commit proof: if
-- the reply is lost before its index is recorded, a retry must stop for
-- operator reconciliation rather than append the same mutation again.
CREATE TABLE IF NOT EXISTS partdist.control_proposal_intent (
    operation_key text PRIMARY KEY CHECK (length(operation_key) BETWEEN 1 AND 256),
    operation_type text NOT NULL CHECK (operation_type IN ('OP_NODE_STATUS', 'OP_PARTITION_SECONDARIES', 'OP_PARTITION_DROP')),
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    journal_index bigint CHECK (journal_index > 0),
    applied boolean NOT NULL DEFAULT false,
    evidence jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(evidence) = 'object'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (NOT applied OR journal_index IS NOT NULL)
);
-- A previous installation of this script may have created the narrower
-- two-operation check. Widen only its type constraint; retain all intents.
ALTER TABLE partdist.control_proposal_intent
    DROP CONSTRAINT IF EXISTS control_proposal_intent_operation_type_check;
ALTER TABLE partdist.control_proposal_intent
    ADD CONSTRAINT control_proposal_intent_operation_type_check
    CHECK (operation_type IN ('OP_NODE_STATUS', 'OP_PARTITION_SECONDARIES', 'OP_PARTITION_DROP'));
REVOKE ALL ON partdist.control_proposal_intent FROM PUBLIC;
COMMENT ON TABLE partdist.control_proposal_intent IS
    'Coordinator-local control proposal intent and observed index. Unknown replies remain pending; rows never replace fresh Raft apply and exact projection checks.';

CREATE OR REPLACE FUNCTION partdist.control_proposal_reserve(
    p_key text, p_type text, p_payload jsonb)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_fresh boolean := false;
    v_row partdist.control_proposal_intent%ROWTYPE;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true) THEN
        RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'control proposal journal requires the coordinator superuser';
    END IF;
    IF p_key IS NULL OR length(p_key) NOT BETWEEN 1 AND 256
       OR p_type NOT IN ('OP_NODE_STATUS', 'OP_PARTITION_SECONDARIES', 'OP_PARTITION_DROP')
       OR p_payload IS NULL OR jsonb_typeof(p_payload) <> 'object'
       OR octet_length(p_payload::text) > 767 THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid control proposal identity or payload';
    END IF;
    IF p_type = 'OP_PARTITION_DROP' THEN
        IF jsonb_typeof(p_payload->'partition_ids') IS DISTINCT FROM 'array' THEN
            RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid partition-drop control payload';
        END IF;
        IF jsonb_array_length(p_payload->'partition_ids') NOT BETWEEN 1 AND 32
           OR EXISTS (SELECT 1 FROM jsonb_array_elements_text(p_payload->'partition_ids') AS x(id)
                       WHERE id !~ '^[1-9][0-9]*$') THEN
            RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid partition-drop control payload';
        END IF;
    ELSIF NOT coalesce((CASE p_type WHEN 'OP_NODE_STATUS' THEN p_payload->>'node_id'
                                   ELSE p_payload->>'partition_id' END) ~ '^[1-9][0-9]*$', false) THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid control proposal target identity';
    END IF;
    IF current_setting('fsync') IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'control proposal intent requires fsync=on';
    END IF;
    PERFORM pg_catalog.set_config('synchronous_commit', 'on', true);
    PERFORM pg_catalog.pg_advisory_xact_lock(1936748897,
        pg_catalog.hashtext(p_type || ':' ||
          CASE p_type WHEN 'OP_NODE_STATUS' THEN coalesce(p_payload->>'node_id', '')
                      WHEN 'OP_PARTITION_SECONDARIES' THEN coalesce(p_payload->>'partition_id', '')
                      ELSE 'all' END));
    IF EXISTS (
        SELECT 1 FROM partdist.control_proposal_intent old
         WHERE old.operation_key <> p_key AND NOT old.applied
           AND old.operation_type = p_type
           AND (CASE p_type
                WHEN 'OP_NODE_STATUS' THEN old.payload->>'node_id' = p_payload->>'node_id'
                WHEN 'OP_PARTITION_SECONDARIES' THEN old.payload->>'partition_id' = p_payload->>'partition_id'
                ELSE true END)) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'an earlier control proposal for this node or shard is still pending',
            HINT = 'Inspect the earlier control_proposal_intent row and its durable Raft outcome before proposing a different payload.';
    END IF;
    INSERT INTO partdist.control_proposal_intent(operation_key, operation_type, payload)
    VALUES (p_key, p_type, p_payload) ON CONFLICT DO NOTHING;
    v_fresh := FOUND;
    SELECT * INTO v_row FROM partdist.control_proposal_intent WHERE operation_key = p_key;
    IF v_row.operation_type IS DISTINCT FROM p_type OR v_row.payload IS DISTINCT FROM p_payload THEN
        RAISE EXCEPTION USING ERRCODE = '23505', MESSAGE = 'control proposal key belongs to a different payload';
    END IF;
    RETURN jsonb_build_object('fresh', v_fresh, 'journal_index', v_row.journal_index,
                              'applied', v_row.applied);
END $fn$;
REVOKE ALL ON FUNCTION partdist.control_proposal_reserve(text, text, jsonb) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.control_proposal_observe(
    p_key text, p_type text, p_payload jsonb, p_index bigint,
    p_applied boolean, p_evidence jsonb DEFAULT '{}'::jsonb)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_row partdist.control_proposal_intent%ROWTYPE;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true) THEN
        RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'control proposal journal requires the coordinator superuser';
    END IF;
    IF p_index IS NULL OR p_index <= 0 OR p_applied IS NULL
       OR p_evidence IS NULL OR jsonb_typeof(p_evidence) <> 'object'
       OR octet_length(p_evidence::text) > 4096 THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid control proposal observation';
    END IF;
    IF current_setting('fsync') IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'control proposal observation requires fsync=on';
    END IF;
    PERFORM pg_catalog.set_config('synchronous_commit', 'on', true);
    SELECT * INTO v_row FROM partdist.control_proposal_intent
     WHERE operation_key = p_key FOR UPDATE;
    IF NOT FOUND OR v_row.operation_type IS DISTINCT FROM p_type
       OR v_row.payload IS DISTINCT FROM p_payload
       OR (v_row.journal_index IS NOT NULL AND v_row.journal_index <> p_index) THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'control proposal observation does not match its reserved intent';
    END IF;
    UPDATE partdist.control_proposal_intent
       SET journal_index = p_index, applied = applied OR p_applied,
           evidence = CASE WHEN p_applied THEN p_evidence ELSE evidence END,
           updated_at = clock_timestamp()
     WHERE operation_key = p_key RETURNING * INTO v_row;
    RETURN jsonb_build_object('journal_index', v_row.journal_index, 'applied', v_row.applied);
END $fn$;
REVOKE ALL ON FUNCTION partdist.control_proposal_observe(text, text, jsonb, bigint, boolean, jsonb) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.control_proposal_reserve_remote(
    p_key text, p_type text, p_payload jsonb)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_host text;
    v_port integer;
    v_raw text;
BEGIN
    SELECT hostname, port INTO v_host, v_port FROM partdist.node_map
     WHERE node_id = current_setting('pg_raft.coordinator_node_id')::integer AND status = 'active';
    IF v_host IS NULL OR NOT coalesce(pg_catalog.citus_is_coordinator(), false) THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'cannot find the coordinator for the control proposal journal';
    END IF;
    v_raw := partdist.addr_exec(v_host, v_port, format(
        'SELECT partdist.control_proposal_reserve(%L,%L,%L::jsonb)::text',
        p_key, p_type, p_payload::text));
    IF v_raw IS NULL OR v_raw = '' THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'control proposal intent reply is unknown',
            HINT = 'Inspect the coordinator control_proposal_intent row; do not send the proposal again until its status is resolved.';
    END IF;
    RETURN v_raw::jsonb;
END $fn$;
REVOKE ALL ON FUNCTION partdist.control_proposal_reserve_remote(text, text, jsonb) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.control_proposal_observe_remote(
    p_key text, p_type text, p_payload jsonb, p_index bigint,
    p_applied boolean, p_evidence jsonb DEFAULT '{}'::jsonb)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_host text;
    v_port integer;
    v_raw text;
BEGIN
    SELECT hostname, port INTO v_host, v_port FROM partdist.node_map
     WHERE node_id = current_setting('pg_raft.coordinator_node_id')::integer AND status = 'active';
    IF v_host IS NULL OR NOT coalesce(pg_catalog.citus_is_coordinator(), false) THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'cannot find the coordinator for the control proposal journal';
    END IF;
    v_raw := partdist.addr_exec(v_host, v_port, format(
        'SELECT partdist.control_proposal_observe(%L,%L,%L::jsonb,%s,%L::boolean,%L::jsonb)::text',
        p_key, p_type, p_payload::text, p_index, p_applied, p_evidence::text));
    IF v_raw IS NULL OR v_raw = '' THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'control proposal observation reply is unknown',
            HINT = 'Inspect the coordinator control_proposal_intent row and the live control projection before retrying.';
    END IF;
    RETURN v_raw::jsonb;
END $fn$;
REVOKE ALL ON FUNCTION partdist.control_proposal_observe_remote(text, text, jsonb, bigint, boolean, jsonb) FROM PUBLIC;

-- Existing installations may still expose this old helper directly. Its
-- group_drop/hardstate_purge sequence is not a local-replica retirement
-- protocol and would make a later same-gid learner rejoin unsafe.
CREATE OR REPLACE FUNCTION partdist.drop_local_replicas(
    p_node integer, p_sids bigint[], p_names text[])
RETURNS text LANGUAGE plpgsql AS $fn$
BEGIN
    RAISE EXCEPTION USING ERRCODE = '0A000',
        MESSAGE = 'legacy local replica cleanup is unsafe',
        HINT = 'This helper drops Raft group and hardstate before a fenced local-retire/rejoin protocol exists. Preserve the source copy and use the future verified migration cleanup path.';
END $fn$;

DROP FUNCTION IF EXISTS partdist.assert_citus_node_converged(text, integer);
CREATE OR REPLACE FUNCTION partdist.assert_citus_node_converged(
    p_host text, p_port integer, p_target_id integer, p_expected_peers text, p_min_control_index bigint)
RETURNS void LANGUAGE plpgsql AS $fn$
DECLARE
    v_coord_host text;
    v_coord_port integer;
    v_node_id integer := current_setting('pg_raft.node_id')::integer;
    v_coord_id integer := current_setting('pg_raft.coordinator_node_id')::integer;
    v_doc jsonb;
    v_final_doc jsonb;
    v_raft_doc jsonb;
    v_group jsonb;
    v_raw text;
    v_coord_sql text;
    v_target_id text;
    v_target_group text;
    v_target_hasmetadata text;
    v_target_synced text;
    v_n integer;
    v_g0_leader text;
    v_g0_leader_count integer := 0;
    r record;
BEGIN
    IF p_host IS NULL OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535
       OR p_target_id IS NULL OR p_target_id NOT BETWEEN 1 AND 65534
       OR p_expected_peers IS NULL OR p_expected_peers = ''
       OR p_min_control_index < 0 THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid node or control-group convergence check parameters';
    END IF;
    SELECT hostname, port INTO v_coord_host, v_coord_port
      FROM partdist.node_map WHERE node_id = v_node_id AND node_id = v_coord_id AND status = 'active';
    IF v_coord_host IS NULL OR v_coord_port IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'cannot identify the active coordinator for Citus metadata verification';
    END IF;
    v_coord_sql := 'SELECT jsonb_build_object('
            ' ''user'', current_user::text, ''database'', current_database()::text,'
            ' ''superuser'', EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname=current_user AND rolsuper),'
            ' ''coordinator'', coalesce(pg_catalog.citus_is_coordinator(),false),'
            ' ''raft_id'', current_setting(''pg_raft.node_id'',true),'
            ' ''coordinator_id'', current_setting(''pg_raft.coordinator_node_id'',true),'
            ' ''nodes'', coalesce((SELECT jsonb_agg(jsonb_build_object('
            '   ''id'', nodeid, ''group'', groupid, ''host'', nodename, ''port'', nodeport,'
            '   ''role'', noderole::text, ''active'', isactive, ''hasmetadata'', hasmetadata,'
            '   ''synced'', metadatasynced) ORDER BY nodeid) FROM pg_catalog.pg_dist_node), ''[]''::jsonb))::text';
    BEGIN
        v_raw := partdist.addr_exec(v_coord_host, v_coord_port, v_coord_sql, false);
        v_doc := v_raw::jsonb;
    EXCEPTION WHEN OTHERS THEN
        v_doc := NULL;
    END;
    IF v_doc IS NULL OR jsonb_typeof(v_doc->'nodes') IS DISTINCT FROM 'array'
       OR v_doc->>'user' IS DISTINCT FROM current_user::text
       OR v_doc->>'database' IS DISTINCT FROM current_database()::text
       OR v_doc->>'superuser' IS DISTINCT FROM 'true'
       OR v_doc->>'coordinator' IS DISTINCT FROM 'true'
       OR v_doc->>'raft_id' IS DISTINCT FROM v_node_id::text
       OR v_doc->>'coordinator_id' IS DISTINCT FROM v_coord_id::text THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'cannot verify the coordinator identity and fresh Citus metadata snapshot',
            HINT = 'Check the management endpoint, matching superuser authentication, and coordinator logs; the registration may already be committed.';
    END IF;
    SELECT count(*), min(j->>'id'), min(j->>'group'), min(j->>'hasmetadata'), min(j->>'synced')
      INTO v_n, v_target_id, v_target_group, v_target_hasmetadata, v_target_synced
      FROM jsonb_array_elements(v_doc->'nodes') AS x(j)
     WHERE j->>'host' = p_host AND j->>'port' = p_port::text
       AND j->>'role' = 'primary' AND j->>'active' = 'true';
    IF v_n <> 1 OR v_target_id IS NULL OR v_target_group IS NULL
       OR v_target_hasmetadata IS NULL OR v_target_synced IS NULL
       OR v_target_id !~ '^[0-9]+$' OR v_target_group !~ '^[0-9]+$'
       OR v_target_hasmetadata NOT IN ('true','false') OR v_target_synced NOT IN ('true','false') THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'target does not have exactly one valid active primary Citus registration',
            HINT = 'Inspect nodeid, groupid, host, port and active primary status before retrying.';
    END IF;
    SELECT count(*) INTO v_n FROM jsonb_array_elements(v_doc->'nodes') AS x(j)
     WHERE j->>'host' = p_host AND j->>'port' = p_port::text;
    IF v_n <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'Citus node registration has an ambiguous target endpoint';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM jsonb_array_elements(v_doc->'nodes') AS x(j)
                    WHERE j->>'host' = v_coord_host AND j->>'port' = v_coord_port::text
                      AND j->>'group' = '0' AND j->>'role' = 'primary'
                      AND j->>'active' = 'true' AND j->>'hasmetadata' = 'true' AND j->>'synced' = 'true') THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'Citus coordinator is missing from the active metadata-node list';
    END IF;
    IF EXISTS (SELECT 1 FROM jsonb_array_elements(v_doc->'nodes') AS x(j)
                WHERE j->>'hasmetadata' = 'true' AND
                      (j->>'active' IS DISTINCT FROM 'true' OR j->>'synced' IS DISTINCT FROM 'true')) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'a Citus metadata node is inactive or not marked synchronized',
            HINT = 'Restore and synchronize all metadata nodes before declaring node addition complete.';
    END IF;
    -- All known Raft nodes must be reachable with the same administrator and
    -- have no native prepared transactions, including nodes without metadata.
    FOR r IN SELECT node_id, hostname, port, status FROM partdist.node_map ORDER BY node_id LOOP
        IF r.status IS DISTINCT FROM 'active' THEN
            RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = format('node %s is not active', r.node_id);
        END IF;
        BEGIN
            v_raw := partdist.addr_exec(r.hostname, r.port, format(
                'SELECT (current_user::text = %L AND current_database()::text = %L '
                'AND EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname=current_user AND rolsuper) '
                'AND current_setting(''pg_raft.node_id'',true) = %L '
                'AND (SELECT count(*) FROM pg_catalog.pg_prepared_xacts) = 0)::text',
                current_user::text, current_database()::text, r.node_id::text), false);
        EXCEPTION WHEN OTHERS THEN
            v_raw := NULL;
        END;
        IF v_raw IS DISTINCT FROM 'true' THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot confirm zero native prepared transactions on node %s (%s:%s)', r.node_id, r.hostname, r.port),
                HINT = 'Check reachability, the same administrator role, node identity and pg_prepared_xacts; do not assume the management transaction rolled back.';
        END IF;
        -- A committed OP_NODE_STATUS can lag on followers even after it is
        -- visible on the coordinator. Observe each node's local registration,
        -- actual group-0 state and apply index, not only SQL GUC reload.
        BEGIN
            v_raw := partdist.addr_exec(r.hostname, r.port, format(
                'SELECT jsonb_build_object('
                ' ''node_id'', current_setting(''pg_raft.node_id'',true),'
                ' ''peers'', current_setting(''pg_raft.peers'',true),'
                ' ''target_entries'', (SELECT count(*) FROM partdist.node_map WHERE node_id = %s AND hostname = %L AND port = %s AND status = ''active''),'
                ' ''endpoint_entries'', (SELECT count(*) FROM partdist.node_map WHERE hostname = %L AND port = %s),'
                ' ''group0'', coalesce((SELECT jsonb_agg(jsonb_build_object('
                '   ''state'', state, ''leader'', leader_node_id, ''size'', cluster_size, ''applied'', last_applied)) '
                '   FROM partdist.pg_raft_group_status() WHERE group_id = 0), ''[]''::jsonb))::text',
                p_target_id, p_host, p_port, p_host, p_port), false);
            v_raft_doc := v_raw::jsonb;
        EXCEPTION WHEN OTHERS THEN
            v_raft_doc := NULL;
        END;
        IF v_raft_doc IS NULL OR v_raft_doc->>'node_id' IS DISTINCT FROM r.node_id::text
           OR v_raft_doc->>'peers' IS DISTINCT FROM p_expected_peers THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot confirm Raft node identity and peers on %s:%s', r.hostname, r.port),
                HINT = 'Check the node, loaded peer list and logs; the Citus registration may already be committed.';
        END IF;
        IF v_raft_doc->>'target_entries' IS DISTINCT FROM '1' OR v_raft_doc->>'endpoint_entries' IS DISTINCT FROM '1' THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('target Raft node registration has not converged on %s:%s', r.hostname, r.port),
                HINT = 'Wait for group 0 to apply the node registration, then inspect node_map on every node before retrying.';
        END IF;
        IF jsonb_typeof(v_raft_doc->'group0') IS DISTINCT FROM 'array' THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot observe group-0 state on %s:%s', r.hostname, r.port);
        END IF;
        IF jsonb_array_length(v_raft_doc->'group0') <> 1 THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot observe exactly one group-0 state on %s:%s', r.hostname, r.port);
        END IF;
        v_group := v_raft_doc->'group0'->0;
        IF coalesce(v_group->>'state','') NOT IN ('leader','follower')
           OR coalesce(v_group->>'leader','') !~ '^[1-9][0-9]*$'
           OR coalesce(v_group->>'size','') !~ '^[0-9]+$'
           OR coalesce(v_group->>'applied','') !~ '^[0-9]+$' THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('group 0 is not in a verifiable leader/follower state on %s:%s', r.hostname, r.port),
                HINT = 'Wait for a stable group-0 leader and inspect the node state.';
        END IF;
        IF (v_group->>'leader')::numeric NOT BETWEEN 1 AND 65534
           OR NOT EXISTS (SELECT 1 FROM partdist.node_map WHERE node_id::text = v_group->>'leader' AND status = 'active') THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('group 0 reports an unknown leader on %s:%s', r.hostname, r.port),
                HINT = 'Wait for a stable leader among the active Raft nodes.';
        END IF;
        IF v_g0_leader IS NULL THEN
            v_g0_leader := v_group->>'leader';
        ELSIF v_g0_leader IS DISTINCT FROM v_group->>'leader' THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('group-0 leader reports differ on node %s:%s', r.hostname, r.port),
                DETAIL = format('previously observed %s; this node reports %s', v_g0_leader, v_group->>'leader'),
                HINT = 'Wait for the election to converge on all nodes before declaring registration complete.';
        END IF;
        IF v_group->>'state' = 'leader' THEN
            IF v_group->>'leader' IS DISTINCT FROM r.node_id::text THEN
                RAISE EXCEPTION USING ERRCODE = '55000',
                    MESSAGE = format('group-0 leader identity is inconsistent on %s:%s', r.hostname, r.port);
            END IF;
            v_g0_leader_count := v_g0_leader_count + 1;
        END IF;
        IF (v_group->>'size')::numeric <> cardinality(string_to_array(p_expected_peers, ',')) THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('group-0 member count has not converged on %s:%s', r.hostname, r.port),
                DETAIL = format('expected %s; reported %s', cardinality(string_to_array(p_expected_peers, ',')), v_group->>'size');
        END IF;
        IF p_min_control_index IS NOT NULL AND (v_group->>'applied')::numeric < p_min_control_index THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('group 0 has not applied the target registration on %s:%s', r.hostname, r.port),
                DETAIL = format('last_applied=%s; required index=%s', v_group->>'applied', p_min_control_index),
                HINT = 'Wait for group-0 catch-up and inspect every node before retrying.';
        END IF;
    END LOOP;
    IF v_g0_leader_count <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('group 0 has %s observed leaders; expected exactly one', v_g0_leader_count),
            HINT = 'Wait for a stable election and recheck every Raft node.';
    END IF;
    -- Verify the target identity in each active metadata node's own snapshot.
    FOR r IN SELECT j->>'host' AS host, j->>'port' AS port, j->>'group' AS group_id
               FROM jsonb_array_elements(v_doc->'nodes') AS x(j)
              WHERE j->>'hasmetadata' = 'true' ORDER BY (j->>'id')::integer LOOP
        IF r.port !~ '^[0-9]+$' OR r.group_id !~ '^[0-9]+$' OR NOT EXISTS (
               SELECT 1 FROM partdist.node_map WHERE hostname = r.host AND port = r.port::integer AND status = 'active') THEN
            RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = format('metadata node %s:%s is not a known active Raft node', r.host, r.port);
        END IF;
        BEGIN
            v_raw := partdist.addr_exec(r.host, r.port::integer, format(
                'SELECT (current_user::text = %L AND current_database()::text = %L '
                'AND EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname=current_user AND rolsuper) '
                'AND (SELECT count(*) FROM pg_catalog.pg_prepared_xacts) = 0 '
                'AND (SELECT count(*) FROM pg_catalog.pg_dist_local_group WHERE groupid = %s) = 1 '
                'AND count(*) FILTER (WHERE nodeid = %s AND groupid = %s AND nodename = %L AND nodeport = %s '
                'AND noderole = ''primary'' AND isactive AND hasmetadata = %L::boolean AND metadatasynced = %L::boolean) = 1 '
                'AND count(*) FILTER (WHERE nodename = %L AND nodeport = %s) = 1)::text FROM pg_catalog.pg_dist_node',
                current_user::text, current_database()::text, r.group_id, v_target_id,
                v_target_group, p_host, p_port, v_target_hasmetadata, v_target_synced, p_host, p_port), false);
        EXCEPTION WHEN OTHERS THEN
            v_raw := NULL;
        END;
        IF v_raw IS DISTINCT FROM 'true' THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('Citus target registration or prepared state is not confirmed on metadata node %s:%s', r.host, r.port),
                HINT = 'Inspect pg_dist_node, pg_dist_local_group and pg_prepared_xacts on every metadata node; registration may already be committed.';
        END IF;
    END LOOP;
    BEGIN
        v_raw := partdist.addr_exec(v_coord_host, v_coord_port, v_coord_sql, false);
        v_final_doc := v_raw::jsonb;
    EXCEPTION WHEN OTHERS THEN
        v_final_doc := NULL;
    END;
    IF v_final_doc IS DISTINCT FROM v_doc THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'Citus coordinator metadata changed or became unavailable during verification',
            HINT = 'Run in a controlled maintenance window, inspect all metadata nodes and prepared transactions, then retry.';
    END IF;
END $fn$;
REVOKE ALL ON FUNCTION partdist.assert_citus_node_converged(text, integer, integer, text, bigint) FROM PUBLIC;

-- A display name is an attribute of the replicated address-book row, not a
-- Raft voter identity or a Citus nodename. OP_NODE_STATUS carries it through
-- the control log and snapshots. The old workerN rendering remains a fallback.
CREATE OR REPLACE FUNCTION shardpg.set_node_name(p_host text, p_port integer, p_name text)
RETURNS text LANGUAGE plpgsql AS $fn$
DECLARE
    v_id integer;
    v_leader integer;
    v_idx bigint := 0;
    v_read text;
    v_error text;
    v_missing text;
    v_key text;
    v_payload jsonb;
    v_ticket jsonb;
    r record;
    i integer;
BEGIN
    PERFORM partdist.dtx_assert_standalone_add();
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true) THEN
        RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'set_node_name requires the Citus coordinator superuser';
    END IF;
    IF p_name IS NULL OR p_name !~ '^[A-Za-z][A-Za-z0-9_.-]{0,62}$'
       OR p_host IS NULL OR p_host !~ '^[A-Za-z0-9_.-]+$'
       OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535 THEN
        RAISE EXCEPTION USING ERRCODE = '22023',
            MESSAGE = 'invalid node display name or address',
            HINT = 'Use a 1..63 character ASCII name beginning with a letter, and the registered DNS/IPv4 address and port.';
    END IF;
    -- The Raft proposal commits independently of the caller transaction;
    -- serialize name choices until every active node has applied the result.
    PERFORM pg_catalog.pg_advisory_xact_lock(1936748897, 2);
    SELECT node_id INTO v_id FROM partdist.node_map
     WHERE hostname = p_host AND port = p_port AND status = 'active';
    IF v_id IS NULL OR NOT EXISTS
       (SELECT 1 FROM pg_catalog.pg_dist_node
         WHERE nodename = p_host AND nodeport = p_port AND noderole = 'primary' AND isactive) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'node is not fully registered as an active worker',
            HINT = 'Complete and verify add_node before assigning its display name.';
    END IF;
    IF EXISTS (SELECT 1 FROM partdist.node_map WHERE display_name = p_name AND node_id <> v_id) THEN
        RAISE EXCEPTION USING ERRCODE = '23505', MESSAGE = 'display name is already used by another node';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_prepared_xacts) THEN
        NULL;
    ELSE
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'native prepared transactions are present on the coordinator';
    END IF;
    FOR i IN 1..30 LOOP
        SELECT leader_node_id INTO v_leader FROM partdist.pg_raft_group_status() WHERE group_id = 0;
        EXIT WHEN coalesce(v_leader, 0) > 0;
        PERFORM pg_catalog.pg_sleep(1);
    END LOOP;
    IF coalesce(v_leader, 0) <= 0 THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'no control-group leader for display-name proposal';
    END IF;
    v_key := format('node-name:%s:%s', v_id, p_name);
    v_payload := jsonb_build_object('node_id', v_id, 'status', 'active',
                                    'hostname', p_host, 'port', p_port,
                                    'display_name', p_name);
    v_ticket := partdist.control_proposal_reserve_remote(v_key, 'OP_NODE_STATUS', v_payload);
    IF v_ticket->>'fresh' = 'true' THEN
        -- A lost reply is unknown even if the leader committed the record.
        -- The durable intent blocks a second proposal with the same key.
        BEGIN
            v_read := partdist.node_exec(v_leader, format(
                'SELECT partdist.pg_raft_group_propose(0, ''OP_NODE_STATUS'', %L)',
                v_payload::text));
        EXCEPTION WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS v_error = MESSAGE_TEXT;
            v_read := NULL;
        END;
        IF coalesce(v_read ~ '^[1-9][0-9]*$', false) THEN
            v_idx := v_read::bigint;
            PERFORM partdist.control_proposal_observe_remote(v_key, 'OP_NODE_STATUS', v_payload,
                                                             v_idx, false);
        END IF;
    ELSE
        v_read := v_ticket->>'journal_index';
        IF coalesce(v_read ~ '^[1-9][0-9]*$', false) THEN
            v_idx := v_read::bigint;
        END IF;
    END IF;
    IF v_idx = 0 THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'node display-name proposal outcome is unknown',
            DETAIL = format('intent key=%s; %s', v_key, coalesce(v_error, 'no committed index was returned')),
            HINT = 'Inspect the durable control log and control_proposal_intent. Repeating this request will not append another proposal until its index is reconciled.';
    END IF;
    FOR i IN 1..60 LOOP
        v_missing := NULL;
        FOR r IN SELECT node_id FROM partdist.node_map WHERE status = 'active' ORDER BY node_id LOOP
            v_read := partdist.node_exec(r.node_id, format(
                'SELECT (EXISTS(SELECT 1 FROM partdist.node_map WHERE node_id = %s AND hostname = %L AND port = %s AND display_name = %L) '
                'AND EXISTS(SELECT 1 FROM partdist.pg_raft_group_status() WHERE group_id = 0 AND last_applied >= %s))::text',
                v_id, p_host, p_port, p_name, v_idx), false);
            IF v_read IS DISTINCT FROM 'true' THEN
                v_missing := concat_ws(',', v_missing, r.node_id::text);
            END IF;
        END LOOP;
        EXIT WHEN v_missing IS NULL;
        PERFORM pg_catalog.pg_sleep(1);
    END LOOP;
    IF v_missing IS NOT NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'display name has not converged on all active nodes',
            DETAIL = format('nodes still unverified: %s; proposal index: %s', v_missing, v_idx),
            HINT = 'The proposal may already be committed. Inspect each node and retry with the same name.';
    END IF;
    PERFORM partdist.control_proposal_observe_remote(v_key, 'OP_NODE_STATUS', v_payload,
        v_idx, true, jsonb_build_object('node_id', v_id, 'display_name', p_name,
                                        'control_index', v_idx));
    RETURN format('node %s (%s:%s) is named %s at control index %s', v_id, p_host, p_port, p_name, v_idx);
END $fn$;
REVOKE ALL ON FUNCTION shardpg.set_node_name(text, integer, text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION shardpg.add_node(p_host text, p_port integer)
RETURNS TABLE (step text, detail text, secs integer) LANGUAGE plpgsql AS $fn$
DECLARE
    t0          timestamptz := clock_timestamp();
    ts          timestamptz;
    v_id        integer;
    v_me        text;                                   -- 新节点在 pg_raft.peers 里的写法：<id>@<host>:<port>
    v_peers     text;
    v_new_peers text;
    v_list      text[];
    v_old_n     integer;                                -- 新节点之外的现有节点数
    v_todo      integer := 0;                           -- ② 里这次真正追加的节点数
    v_v         text;
    r           record;
    v_n         integer;
    v_g0        integer;
    v_idx       bigint := 0;
    v_local_versions text;
    v_remote_versions text;
    v_cluster_uuid text;
    v_bootstrap_voters text;
    v_already   boolean := false;
    v_coord_host text;
    v_coord_port integer;
    v_invoker   text := current_user;
    v_admin_error text;
    v_admin_malformed boolean := false;
    v_registered text;
    v_control_key text;
    v_control_payload jsonb;
    v_control_ticket jsonb;
    v_unverified text;
    i           integer;
BEGIN
    -- Do not make any remote/autocommit changes before verifying the caller.
    PERFORM partdist.dtx_assert_standalone_add();
    IF NOT coalesce(pg_catalog.citus_is_coordinator(), false) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'add_node must be called on the Citus coordinator',
            HINT = 'Connect to the coordinator database, then retry. No remote changes were made.';
    END IF;
    IF p_host IS NULL OR p_host !~ '^[A-Za-z0-9_.-]+$' OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535 THEN
        RAISE EXCEPTION USING ERRCODE = '22023',
            MESSAGE = 'invalid target host or port',
            DETAIL = format('host=%s port=%s; pg_raft.peers requires a DNS name or IPv4 address and port 1..65535', p_host, p_port),
            HINT = 'IPv6 peer syntax is not supported by the current Raft parser.';
    END IF;
    IF current_setting('shardpg.first_shard_coordinator', true) IS DISTINCT FROM 'on' OR
       to_regprocedure('partdist.dtx_coordinate(bigint)') IS NULL OR
       to_regprocedure('partdist.dtx_choose_commit(bigint,bigint,bigint[])') IS NULL OR
       to_regprocedure('partdist.dtx_router_hooks_ready()') IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'first-shard transaction protocol is disabled or incomplete on the coordinator',
            HINT = 'Enable shardpg.first_shard_coordinator and install both first-shard SQL definitions; verify the matching binary hooks separately.';
    END IF;
    IF partdist.dtx_router_hooks_ready() IS DISTINCT FROM true THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'first-shard transaction hooks are not bound on the coordinator',
            HINT = 'Install the matching Citus 0004 and ShardPG builds, then restart before adding a node.';
    END IF;
    IF coalesce(current_setting('pg_raft.raft_enabled', true), 'off') <> 'on' THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'Raft is not enabled on the coordinator',
            HINT = 'Start the coordinator with pg_raft.raft_enabled=on before adding a worker.';
    END IF;
    -- One coordinator must not construct two different suffixes concurrently.
    PERFORM pg_catalog.pg_advisory_xact_lock(1936748897, 1);
    v_peers := current_setting('pg_raft.peers');
    IF v_peers IS NULL OR v_peers = '' THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'coordinator pg_raft.peers is empty',
            HINT = 'Configure and start the existing control group before adding a worker.';
    END IF;
    SELECT nm.hostname, nm.port INTO v_coord_host, v_coord_port
      FROM partdist.node_map nm
     WHERE nm.node_id = current_setting('pg_raft.node_id')::integer
       AND nm.node_id = current_setting('pg_raft.coordinator_node_id')::integer
       AND nm.status = 'active';
    IF v_coord_host IS NULL OR v_coord_port IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'cannot identify the active Raft coordinator management endpoint',
            HINT = 'Check pg_raft.node_id, pg_raft.coordinator_node_id and partdist.node_map.';
    END IF;
    -- ① 新节点：连得上、三个扩展装好了、pg_raft.peers = 现有列表 + 它自己
    -- ★ P7-N105：可以续做。①–③ 是在各节点上单独执行的（ALTER SYSTEM、控制面提案），函数中途出错回滚时
    --   撤不掉（现场：④ citus_add_node 提交时出错，重跑就报"节点号已经在集群里"）⇒ 按现状判断哪几步已经做过，
    --   做过的跳过，从没做完的那步接着做
    ts := clock_timestamp();
    v_v := partdist.addr_exec(p_host, p_port, 'SHOW pg_raft.node_id');
    IF v_v IS NULL OR v_v !~ '^[0-9]{1,5}$' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('cannot read a valid pg_raft.node_id on %s:%s', p_host, p_port),
            DETAIL = format('reported value: %s', coalesce(v_v, '<unknown>')),
            HINT = 'Load the matching pg_raft library and configure a unique node id in the range 1..65534.';
    END IF;
    v_id := v_v::integer;
    IF v_id NOT BETWEEN 1 AND 65534 THEN
        RAISE EXCEPTION USING ERRCODE = '22023',
            MESSAGE = format('target node id %s cannot be safely used for targeted baselines', v_id),
            HINT = 'Assign a unique pg_raft.node_id in the range 1..65534 before joining.';
    END IF;
    v_me := v_id || '@' || p_host || ':' || p_port;
    SELECT format('%s:%s', hostname, port) INTO v_v FROM partdist.node_map
     WHERE node_id = v_id AND (hostname <> p_host OR port <> p_port);
    IF FOUND THEN
        RAISE EXCEPTION '节点号 % 已被别的节点占用（node_map 里登记的是 %）', v_id, v_v;
    END IF;
    SELECT node_id::text INTO v_v FROM partdist.node_map
     WHERE node_id <> v_id AND hostname = p_host AND port = p_port;
    IF FOUND THEN
        RAISE EXCEPTION '%:% 在 node_map 里登记的是节点 %，新节点报的是 %', p_host, p_port, v_v, v_id;
    END IF;
    IF EXISTS (SELECT 1 FROM partdist.node_map
               WHERE hostname = p_host AND port = p_port AND node_id <> v_id) THEN
        RAISE EXCEPTION USING ERRCODE = '42710', MESSAGE = format('endpoint %s:%s is already used in node_map', p_host, p_port),
            HINT = 'Use a unique host and port pair, and a unique node ID.';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_dist_node WHERE nodeport = p_port AND nodename = p_host) THEN
        IF EXISTS (SELECT 1 FROM partdist.node_map WHERE node_id = v_id AND hostname = p_host AND port = p_port AND status = 'active')
           AND EXISTS (SELECT 1 FROM pg_catalog.pg_dist_node WHERE nodename = p_host AND nodeport = p_port AND noderole = 'primary' AND isactive)
           AND v_me = ANY (string_to_array(v_peers, ',')) THEN
            v_already := true;
        ELSE
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('target %s:%s exists in Citus but its Raft registration is inconsistent', p_host, p_port),
                HINT = 'Inspect pg_dist_node, partdist.node_map, and pg_raft.peers; repair the partial registration before retrying.';
        END IF;
    END IF;
    v_list := string_to_array(v_peers, ',');
    IF v_already THEN
        v_new_peers := v_peers;
    ELSIF v_list[array_length(v_list, 1)] = v_me THEN
        -- 上次已经做过 ②（master 自己的 peers 以新节点结尾）：v_peers 还原成追加前的列表
        v_new_peers := v_peers;
        v_peers := array_to_string(v_list[1:array_length(v_list, 1) - 1], ',');
    ELSIF EXISTS (SELECT 1 FROM unnest(v_list) e
                   WHERE split_part(e, '@', 1) = v_id::text OR split_part(e, '@', 2) = p_host || ':' || p_port) THEN
        RAISE EXCEPTION '节点号 % 或地址 %:% 已在 pg_raft.peers 里，但不是最后一个：%', v_id, p_host, p_port, v_peers;
    ELSE
        IF coalesce(array_length(v_list, 1), 0) >= 32 THEN
            RAISE EXCEPTION USING ERRCODE = '54000', MESSAGE = 'pg_raft.peers already contains the maximum 32 nodes',
                HINT = 'The limit includes the coordinator; reduce the topology or use a compatible build with a larger capacity.';
        END IF;
        v_new_peers := v_peers || ',' || v_me;
    END IF;
    -- Every voting peer must be represented by exactly one known, active
    -- endpoint before changing any node's persistent configuration.  In a
    -- resumed add, v_peers is the old list and node_map may already contain
    -- the target; it is deliberately excluded until the add is complete.
    IF EXISTS (SELECT 1 FROM unnest(string_to_array(v_peers, ',')) AS p(peer)
               GROUP BY p.peer HAVING count(*) <> 1)
       OR EXISTS (SELECT 1 FROM unnest(string_to_array(v_peers, ',')) AS p(peer)
                  WHERE NOT EXISTS (
                      SELECT 1 FROM partdist.node_map nm
                       WHERE (v_already OR nm.node_id <> v_id)
                         AND p.peer = format('%s@%s:%s', nm.node_id, nm.hostname, nm.port)
                         AND nm.status = 'active'))
       OR EXISTS (SELECT 1 FROM partdist.node_map nm
                   WHERE (v_already OR nm.node_id <> v_id)
                     AND (nm.status IS DISTINCT FROM 'active'
                          OR NOT (format('%s@%s:%s', nm.node_id, nm.hostname, nm.port)
                                  = ANY (string_to_array(v_peers, ','))))) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'control-group peers and active node_map entries do not match',
            DETAIL = 'Every existing voter must have exactly one matching active node_id, hostname and port.',
            HINT = 'Inspect pg_raft.peers and partdist.node_map on all nodes; repair or finish the earlier membership change before adding a new node.';
    END IF;
    SELECT count(*) INTO v_old_n FROM partdist.node_map WHERE node_id <> v_id;
    v_v := partdist.addr_exec(p_host, p_port,
        'SELECT string_agg(extname, '','' ORDER BY extname) FROM pg_extension WHERE extname IN (''citus'', ''pg_partdist'', ''pg_raft'')');
    IF v_v IS DISTINCT FROM 'citus,pg_partdist,pg_raft' THEN
        RAISE EXCEPTION '新节点 %:% 的扩展不全（有：%），先在它上面 CREATE EXTENSION citus / pg_partdist / pg_raft', p_host, p_port, v_v;
    END IF;
    v_v := partdist.addr_exec(p_host, p_port, 'SHOW pg_raft.raft_enabled');
    IF v_v IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = format('Raft is not enabled on %s:%s', p_host, p_port),
            DETAIL = format('pg_raft.raft_enabled=%s', coalesce(v_v, '<unknown>')),
            HINT = 'Set pg_raft.raft_enabled=on in the target configuration and restart it.';
    END IF;
    v_v := partdist.addr_exec(p_host, p_port, 'SHOW max_prepared_transactions');
    IF v_v IS NULL OR v_v !~ '^[0-9]+$' THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = format('could not read prepared transaction capacity on %s:%s', p_host, p_port),
            HINT = 'Check the PostgreSQL target configuration and connectivity.';
    END IF;
    IF v_v::bigint = 0 THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = format('prepared transactions are unavailable on %s:%s', p_host, p_port),
            DETAIL = format('max_prepared_transactions=%s', coalesce(v_v, '<unknown>')),
            HINT = 'Configure a positive capacity for two-phase transactions and restart the target.';
    END IF;
    v_v := partdist.addr_exec(p_host, p_port,
        'SELECT (btrim(coalesce(current_setting(''pg_partdist.tso_conninfo'', true), '''')) <> '''')::text');
    IF v_v IS DISTINCT FROM 'true' THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = format('TSO connection is not configured on %s:%s', p_host, p_port),
            HINT = 'Set pg_partdist.tso_conninfo to the cluster TSO endpoint and verify authentication and connectivity.';
    END IF;
    IF partdist.addr_exec(p_host, p_port, 'SHOW server_version_num') IS DISTINCT FROM current_setting('server_version_num') THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('PostgreSQL version mismatch on %s:%s', p_host, p_port),
            HINT = 'Install the same PostgreSQL build and required ShardPG patches on all nodes.';
    END IF;
    SELECT string_agg(format('%s:%s', extname, extversion), ',' ORDER BY extname)
      INTO v_local_versions FROM pg_extension WHERE extname IN ('citus', 'pg_partdist', 'pg_raft');
    v_remote_versions := partdist.addr_exec(p_host, p_port,
        'SELECT string_agg(format(''%s:%s'', extname, extversion), '','' ORDER BY extname) FROM pg_extension WHERE extname IN (''citus'', ''pg_partdist'', ''pg_raft'')');
    IF v_remote_versions IS DISTINCT FROM v_local_versions THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'extension version mismatch',
            DETAIL = format('coordinator: %s; target %s:%s: %s', v_local_versions, p_host, p_port, v_remote_versions),
            HINT = 'Install compatible Citus, pg_partdist and pg_raft extensions on the target.';
    END IF;
    -- The CLI performs this check too, but direct SQL callers must not be able
    -- to enroll a node with a different immutable cluster or genesis voter
    -- identity.  A common pg_raft.peers string is only an address book.
    IF to_regprocedure('partdist.pg_raft_cluster_uuid()') IS NULL
       OR to_regprocedure('partdist.pg_raft_bootstrap_voters()') IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'coordinator lacks immutable Raft cluster identity functions',
            HINT = 'Upgrade pg_raft SQL and binary on every node before node addition.';
    END IF;
    v_cluster_uuid := partdist.pg_raft_cluster_uuid()::text;
    v_bootstrap_voters := partdist.pg_raft_bootstrap_voters()::text;
    IF v_cluster_uuid !~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
       OR v_bootstrap_voters !~ '^[1-9][0-9]*(,[1-9][0-9]*)*$' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'coordinator immutable Raft identity is malformed',
            HINT = 'Inspect the pg_raft initdb manifest and refuse automatic recovery of damaged identity.';
    END IF;
    IF partdist.addr_exec(p_host, p_port,
           'SELECT (to_regprocedure(''partdist.pg_raft_cluster_uuid()'') IS NOT NULL '
           'AND to_regprocedure(''partdist.pg_raft_bootstrap_voters()'') IS NOT NULL)::text')
       IS DISTINCT FROM 'true' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('target %s:%s lacks immutable Raft identity functions', p_host, p_port),
            HINT = 'Install the matching pg_raft SQL and binary, then verify its initdb manifest.';
    END IF;
    IF partdist.addr_exec(p_host, p_port, 'SELECT partdist.pg_raft_cluster_uuid()::text')
       IS DISTINCT FROM v_cluster_uuid
       OR partdist.addr_exec(p_host, p_port, 'SELECT partdist.pg_raft_bootstrap_voters()::text')
       IS DISTINCT FROM v_bootstrap_voters THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('target %s:%s has a different Raft cluster or genesis voter identity', p_host, p_port),
            HINT = 'Prepare a new target PGDATA with the coordinator cluster UUID and immutable bootstrap voter list; do not copy another node directory.';
    END IF;
    IF partdist.addr_exec(p_host, p_port,
           'SELECT (current_setting(''shardpg.first_shard_coordinator'',true) = ''on'' AND to_regprocedure(''partdist.dtx_coordinate(bigint)'') IS NOT NULL AND to_regprocedure(''partdist.dtx_choose_commit(bigint,bigint,bigint[])'') IS NOT NULL AND to_regprocedure(''partdist.dtx_router_hooks_ready()'') IS NOT NULL)::text') IS DISTINCT FROM 'true' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'first-shard transaction protocol is disabled or incomplete on the target',
            HINT = 'Enable shardpg.first_shard_coordinator and install the matching transaction SQL; verify binary hooks separately before joining.';
    END IF;
    IF partdist.addr_exec(p_host, p_port, 'SELECT partdist.dtx_router_hooks_ready()::text') IS DISTINCT FROM 'true' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('first-shard transaction hooks are not bound on %s:%s', p_host, p_port),
            HINT = 'Install matching Citus 0004 and ShardPG binaries and restart the target.';
    END IF;
    v_v := partdist.addr_exec(p_host, p_port, 'SHOW pg_raft.peers');
    IF v_v IS DISTINCT FROM v_new_peers THEN
        RAISE EXCEPTION '新节点的 pg_raft.peers 应为 %，现为 %', v_new_peers, v_v;
    END IF;
    IF v_already THEN
        -- Peers and SQL registration can survive an unsafe or partial legacy
        -- attempt.  They are an address book and projections, not a durable
        -- committed control-group voter proof.  Do not claim idempotent
        -- completion or rebuild target identities from this observation.
        RAISE EXCEPTION USING ERRCODE = '0A000',
            MESSAGE = format('node %s is registered but its committed membership outcome is unverified', v_id),
            HINT = 'Preserve all node data and inspect the control-group durable configuration, Citus metadata and target identity. Resume with the same operation ID only after proof-bearing membership status is implemented.';
    END IF;
    -- Reloading a longer peers list changes group 0 voters.  Until there is a
    -- crash-safe membership protocol, do not let a version/leader precheck
    -- masquerade as a safe change.  This precedes ALTER SYSTEM on every node.
    IF to_regprocedure('partdist.pg_raft_group_membership_change_supported(bigint)') IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '0A000',
            MESSAGE = 'safe control-group membership change capability is unavailable',
            HINT = 'Install matching pg_raft binary and SQL on all nodes. This call did not change peers; earlier attempts may have.';
    END IF;
    BEGIN
        IF partdist.pg_raft_group_membership_change_supported(0::bigint) IS DISTINCT FROM true THEN
            RAISE EXCEPTION USING ERRCODE = '0A000',
                MESSAGE = 'safe control-group membership change is not supported',
                HINT = 'This call did not change peers; earlier attempts may have. A durable, validated group 0 membership protocol is required.';
        END IF;
    EXCEPTION WHEN undefined_function OR object_not_in_prerequisite_state THEN
        RAISE EXCEPTION USING ERRCODE = '0A000',
            MESSAGE = 'cannot verify safe control-group membership change capability',
            HINT = 'This call did not change peers; earlier attempts may have. Check the loaded pg_raft library and SQL definitions.';
    END;
    -- The code below predates the durable learner protocol: it treats an
    -- address-book suffix as an enrollment checkpoint and reloads peers on
    -- voters before a nonvoting member has caught up. A capability result
    -- alone cannot make that ordering safe. Keep it unreachable until this
    -- orchestration is replaced with verified learner/config transitions.
    RAISE EXCEPTION USING ERRCODE = '0A000',
        MESSAGE = 'add_node orchestration is not yet safe for membership changes',
        HINT = 'This call made no persistent changes; earlier attempts may have. Preserve the target and inspect peer, Raft and Citus state. Require durable learner add, catch-up, joint promotion and final configuration before Citus registration.';
    SELECT leader_node_id INTO v_g0 FROM partdist.pg_raft_group_status() WHERE group_id = 0;
    IF coalesce(v_g0, 0) <= 0 THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'control group 0 has no known leader',
            HINT = 'Restore the control group quorum before changing pg_raft.peers.';
    END IF;
    step := 'new node ready'; secs := round(extract(epoch FROM clock_timestamp() - ts));
    detail := format('%s (node id %s, %s:%s): extensions installed, pg_raft.peers = the %s existing nodes + itself',
                     shardpg.node_name(v_id), v_id, p_host, p_port, v_old_n);
    RETURN NEXT;

    -- ② 各节点 pg_raft.peers 末尾追加新节点：ALTER SYSTEM + reload，不重启（只许追加一个，见 pg_raft_peers_check_hook）
    --   已经是新列表的节点（上次做过）跳过
    ts := clock_timestamp();
    FOR r IN SELECT node_id, hostname, port FROM partdist.node_map WHERE node_id <> v_id ORDER BY node_id LOOP
        v_v := partdist.addr_exec(r.hostname, r.port, 'SHOW pg_raft.peers');
        IF v_v <> v_peers AND v_v <> v_new_peers THEN
            RAISE EXCEPTION '节点 %（%:%）的 pg_raft.peers 与 master 不一致：%', r.node_id, r.hostname, r.port, v_v;
        END IF;
    END LOOP;
    FOR r IN SELECT node_id, hostname, port FROM partdist.node_map WHERE node_id <> v_id ORDER BY node_id LOOP
        IF partdist.addr_exec(r.hostname, r.port, 'SHOW pg_raft.peers') <> v_new_peers THEN
            PERFORM partdist.addr_exec(r.hostname, r.port, format('ALTER SYSTEM SET pg_raft.peers = %L', v_new_peers));
            PERFORM partdist.addr_exec(r.hostname, r.port, 'SELECT pg_reload_conf()');
            v_todo := v_todo + 1;
        END IF;
    END LOOP;
    FOR i IN 1..30 LOOP
        SELECT count(*) INTO v_n FROM partdist.node_map nm
         WHERE nm.node_id <> v_id
           AND partdist.addr_exec(nm.hostname, nm.port, 'SHOW pg_raft.peers', false) IS DISTINCT FROM v_new_peers;
        EXIT WHEN v_n = 0;
        PERFORM pg_catalog.pg_sleep(1);
    END LOOP;
    IF v_n > 0 THEN
        RAISE EXCEPTION '% 个节点 reload 之后 pg_raft.peers 仍是旧值（看各节点日志里 pg_raft.peers 的报错）', v_n;
    END IF;
    IF v_todo > 0 THEN
        PERFORM pg_catalog.pg_sleep(2);     -- 等各节点的 Raft 进程在下一次 tick 换上新表
    END IF;
    step := 'append pg_raft.peers'; secs := round(extract(epoch FROM clock_timestamp() - ts));
    detail := format('reloaded on %s nodes%s; control-plane group 0 members %s -> %s, quorum %s',
                     v_old_n,
                     CASE WHEN v_todo < v_old_n THEN format(' (%s of them already appended by an earlier run)', v_old_n - v_todo) ELSE '' END,
                     v_old_n, v_old_n + 1, (v_old_n + 1) / 2 + 1);
    RETURN NEXT;

    -- ③ 控制面登记地址。正索引只证明日志提交；各节点的 SQL
    -- node_map 投影还必须在该索引应用以后分别核对。先独立持久化
    -- 提案意图，答复丢失时禁止重发同一项控制变更。
    ts := clock_timestamp();
    FOR i IN 1..30 LOOP
        SELECT leader_node_id INTO v_g0 FROM partdist.pg_raft_group_status() WHERE group_id = 0;
        EXIT WHEN coalesce(v_g0, 0) > 0;
        PERFORM pg_catalog.pg_sleep(1);
    END LOOP;
    IF coalesce(v_g0, 0) <= 0 THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'control group has no leader for node registration';
    END IF;
    v_control_key := format('node-add:%s', v_id);
    v_control_payload := jsonb_build_object('node_id', v_id, 'status', 'active',
                                            'hostname', p_host, 'port', p_port);
    v_control_ticket := partdist.control_proposal_reserve_remote(
        v_control_key, 'OP_NODE_STATUS', v_control_payload);
    IF v_control_ticket->>'fresh' = 'true' THEN
        BEGIN
            v_v := partdist.node_exec(v_g0, format(
                'SELECT partdist.pg_raft_group_propose(0, ''OP_NODE_STATUS'', %L)',
                v_control_payload::text));
        EXCEPTION WHEN OTHERS THEN
            v_v := NULL;
        END;
        IF coalesce(v_v ~ '^[1-9][0-9]*$', false) THEN
            v_idx := v_v::bigint;
            PERFORM partdist.control_proposal_observe_remote(
                v_control_key, 'OP_NODE_STATUS', v_control_payload, v_idx, false);
        END IF;
    ELSE
        v_v := v_control_ticket->>'journal_index';
        IF coalesce(v_v ~ '^[1-9][0-9]*$', false) THEN
            v_idx := v_v::bigint;
        END IF;
    END IF;
    IF v_idx <= 0 THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'control-group node registration outcome is unknown',
            DETAIL = format('intent key=%s; no committed index is recorded', v_control_key),
            HINT = 'Inspect the durable control log and control_proposal_intent. Repeating add_node will not append another proposal until the original outcome is reconciled.';
    END IF;
    FOR i IN 1..180 LOOP
        v_unverified := NULL;
        FOR r IN SELECT node_id, hostname, port FROM partdist.node_map
                  WHERE node_id <> v_id ORDER BY node_id LOOP
            v_v := partdist.addr_exec(r.hostname, r.port, format(
                'SELECT ((SELECT count(*) FROM partdist.node_map WHERE node_id = %s AND hostname = %L AND port = %s AND status = ''active'') = 1 '
                'AND (SELECT count(*) FROM partdist.node_map WHERE hostname = %L AND port = %s) = 1 '
                'AND EXISTS (SELECT 1 FROM partdist.pg_raft_group_status() WHERE group_id = 0 AND last_applied >= %s))::text',
                v_id, p_host, p_port, p_host, p_port, v_idx), false);
            IF v_v IS DISTINCT FROM 'true' THEN
                v_unverified := concat_ws(',', v_unverified, r.node_id::text);
            END IF;
        END LOOP;
        v_v := partdist.addr_exec(p_host, p_port, format(
            'SELECT (current_setting(''pg_raft.node_id'',true) = %L '
            'AND (SELECT count(*) FROM partdist.node_map WHERE node_id = %s AND hostname = %L AND port = %s AND status = ''active'') = 1 '
            'AND (SELECT count(*) FROM partdist.node_map WHERE hostname = %L AND port = %s) = 1 '
            'AND EXISTS (SELECT 1 FROM partdist.pg_raft_group_status() WHERE group_id = 0 AND last_applied >= %s))::text',
            v_id::text, v_id, p_host, p_port, p_host, p_port, v_idx), false);
        IF v_v IS DISTINCT FROM 'true' THEN
            v_unverified := concat_ws(',', v_unverified, v_id::text);
        END IF;
        EXIT WHEN v_unverified IS NULL;
        PERFORM pg_catalog.pg_sleep(1);
    END LOOP;
    IF v_unverified IS NOT NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'control-plane node registration is committed but its SQL projection is pending',
            DETAIL = format('control index=%s; unverified node IDs=%s', v_idx, v_unverified),
            HINT = 'Keep the operation pending. Inspect group 0 last_applied and exact node_map on each listed node; retry with the same operation after apply catches up.';
    END IF;
    PERFORM partdist.control_proposal_observe_remote(
        v_control_key, 'OP_NODE_STATUS', v_control_payload, v_idx, true,
        jsonb_build_object('node_id', v_id, 'hostname', p_host, 'port', p_port,
                           'control_index', v_idx, 'verified_nodes', v_old_n + 1));
    step := 'join control plane'; secs := round(extract(epoch FROM clock_timestamp() - ts));
    detail := format('%s:%s registered at group 0 log index %s; each node applied the entry and has the exact address row', p_host, p_port, v_idx);
    RETURN NEXT;

    -- ④ Only this fixed metadata registration runs in a fresh, independently
    -- committed coordinator connection.  Business sessions keep first-shard
    -- coordination enabled.  A single SQL result is essential: Citus's
    -- master_run_on_worker checks only the first result of a multi-command SQL.
    ts := clock_timestamp();
    v_admin_error := NULL;
    BEGIN
        v_v := partdist.addr_exec(v_coord_host, v_coord_port, format(
            'WITH auth AS MATERIALIZED ('
            ' SELECT current_user::text AS u, current_database()::text AS db, '
            '        EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper) AS su,'
            '        coalesce(pg_catalog.citus_is_coordinator(), false) AS coordinator,'
            '        current_setting(''pg_raft.node_id'')::integer AS node_id,'
            '        current_setting(''pg_raft.coordinator_node_id'')::integer AS coordinator_id), '
            'settings AS MATERIALIZED ('
            ' SELECT pg_catalog.set_config(''shardpg.first_shard_coordinator'', ''off'', true) AS v '
            ' FROM auth WHERE su AND coordinator AND u = %L AND db = %L AND node_id = %s AND coordinator_id = %s) '
            'SELECT pg_catalog.citus_add_node(%L, %s)::text FROM settings WHERE v = ''off''',
            v_invoker, current_database(), current_setting('pg_raft.node_id')::integer,
            current_setting('pg_raft.coordinator_node_id')::integer, p_host, p_port));
        IF v_v IS NULL OR v_v !~ '^[0-9]+$' THEN
            v_admin_malformed := true;
            v_admin_error := 'The isolated coordinator connection did not confirm its role, database, node identity and registration result.';
        END IF;
    EXCEPTION WHEN OTHERS THEN
        -- Do not echo arbitrary remote error text: libpq diagnostics or
        -- extension messages may include connection settings or credentials.
        GET STACKED DIAGNOSTICS v_admin_error = MESSAGE_TEXT;
        v_admin_error := CASE
            WHEN v_admin_error ~* 'password authentication failed|no pg_hba.conf entry' THEN
                'The isolated coordinator connection failed authentication; inspect pg_hba.conf and server-side credentials.'
            WHEN v_admin_error ~* 'permission denied|must be superuser|insufficient privilege' THEN
                'The isolated coordinator connection lacks management privileges; verify the same superuser role on the coordinator.'
            WHEN v_admin_error ~* 'connection refused|could not connect|connection lost|timed out' THEN
                'The isolated coordinator connection failed or was interrupted; verify its advertised endpoint and network.'
            ELSE 'The isolated coordinator registration failed or its response was lost; inspect coordinator and worker logs.'
        END;
    END;
    -- A response can be lost after the independent transaction has committed.
    -- Read a fresh snapshot over a different connection; the caller's current
    -- SQL statement may retain an older snapshot and cannot prove this outcome.
    FOR i IN 1..15 LOOP
        BEGIN
            v_registered := partdist.addr_exec(v_coord_host, v_coord_port, format(
                'SELECT ((SELECT current_user::text = %L AND current_database()::text = %L '
                ' AND EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper) '
                ' AND coalesce(pg_catalog.citus_is_coordinator(), false) '
                ' AND current_setting(''pg_raft.node_id'')::integer = %s '
                ' AND current_setting(''pg_raft.coordinator_node_id'')::integer = %s) '
                ' AND count(*) FILTER (WHERE nodename = %L AND nodeport = %s AND noderole = ''primary'' AND isactive) = 1 '
                ' AND count(*) FILTER (WHERE nodename = %L AND nodeport = %s) = 1)::text FROM pg_catalog.pg_dist_node',
                v_invoker, current_database(), current_setting('pg_raft.node_id')::integer,
                current_setting('pg_raft.coordinator_node_id')::integer, p_host, p_port, p_host, p_port), false);
        EXCEPTION WHEN OTHERS THEN
            -- Connection diagnostics can contain conninfo; retain only the
            -- generic outcome here and leave details in protected server logs.
            v_registered := NULL;
        END;
        EXIT WHEN v_registered = 'true';
        PERFORM pg_catalog.pg_sleep(1);
    END LOOP;
    IF v_admin_malformed OR v_admin_error IS NOT NULL OR v_registered IS DISTINCT FROM 'true' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'Citus node registration failed or its outcome is unknown',
            DETAIL = concat_ws(' ',
                coalesce(v_admin_error, 'No unique active primary registration became visible on the coordinator.'),
                CASE WHEN v_registered = 'true' THEN
                    'The coordinator has a matching registration; this alone does not prove all metadata workers committed.'
                END),
            HINT = 'The management transaction commits independently. Inspect Citus metadata, native prepared transactions and logs on all metadata workers before retrying; do not assume rollback.';
    END IF;
    PERFORM partdist.assert_citus_node_converged(p_host, p_port, v_id, v_new_peers, v_idx);
    PERFORM partdist.addr_exec(p_host, p_port, 'SELECT partdist.rebuild_shard_identity()');
    step := 'shardpg add worker'; secs := round(extract(epoch FROM clock_timestamp() - ts));
    detail := format('%s:%s registered as a worker; metadata-node registrations and prepared transactions were checked at this time. Run in a controlled maintenance window and verify complete table metadata separately; no shards were migrated.', p_host, p_port);
    RETURN NEXT;

    step := 'done'; secs := round(extract(epoch FROM clock_timestamp() - t0));
    detail := format('%s (%s:%s) joined the cluster, no node was restarted', shardpg.node_name(v_id), p_host, p_port);
    RETURN NEXT;
END $fn$;

COMMENT ON FUNCTION shardpg.add_node(text, integer) IS
    '新节点入簇；须由超级用户在事务块外单独调用。控制组成员变更能力未实现时禁止新增；中断或超时后应先核查各节点的实际状态和错误信息，确认满足续做条件后再使用相同参数重试。';

CREATE OR REPLACE FUNCTION shardpg.remove_node_check(p_host text, p_port integer)
RETURNS TABLE(check_name text, ok boolean, detail text) LANGUAGE plpgsql AS $fn$
DECLARE
    v_id integer;
    v_coord integer;
    v_n bigint;
    v_res text;
    v_error text;
    r record;
BEGIN
    IF NOT coalesce(pg_catalog.citus_is_coordinator(), false) THEN
        RETURN QUERY SELECT 'coordinator'::text, false, 'connect to the Citus coordinator'::text;
        RETURN;
    END IF;
    IF p_host IS NULL OR p_host !~ '^[A-Za-z0-9_.-]+$' OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535 THEN
        RETURN QUERY SELECT 'target'::text, false, 'invalid host or port; DNS/IPv4 and port 1..65535 are required'::text;
        RETURN;
    END IF;
    SELECT node_id INTO v_id FROM partdist.node_map WHERE hostname=p_host AND port=p_port;
    IF v_id IS NULL THEN
        RETURN QUERY SELECT 'target'::text, false, format('target %s:%s is not registered in node_map', p_host, p_port);
        RETURN;
    END IF;
    v_coord := current_setting('pg_raft.coordinator_node_id')::integer;
    RETURN QUERY SELECT 'target'::text, v_id <> v_coord,
        CASE WHEN v_id = v_coord THEN 'the coordinator cannot be removed as a worker'
             ELSE format('target node id %s at %s:%s', v_id, p_host, p_port) END;
    SELECT count(*) INTO v_n FROM partdist.node_map WHERE hostname=p_host AND port=p_port;
    RETURN QUERY SELECT 'unique_endpoint'::text, v_n = 1,
        format('%s entries use endpoint %s:%s; management requires an unambiguous host and port pair', v_n, p_host, p_port);
    SELECT count(*) INTO v_n FROM pg_catalog.pg_dist_node WHERE nodename=p_host AND nodeport=p_port;
    RETURN QUERY SELECT 'citus_registration'::text, v_n = 1,
        format('%s matching Citus node registrations', v_n);
    SELECT count(*) INTO v_n FROM partdist.partition_map
     WHERE primary_node=v_id OR v_id=ANY(coalesce(secondary_nodes, ARRAY[]::integer[]));
    RETURN QUERY SELECT 'registered_shards'::text, v_n = 0,
        format('%s shard registrations still name this node; migrate them first', v_n);
    SELECT count(*) INTO v_n FROM pg_catalog.pg_dist_placement pl
     JOIN pg_catalog.pg_dist_node nd ON nd.groupid=pl.groupid
     WHERE nd.nodename=p_host AND nd.nodeport=p_port;
    RETURN QUERY SELECT 'citus_placements'::text, v_n = 0,
        format('%s Citus placements still name this node', v_n);
    SELECT count(*) INTO v_n FROM partdist.scale_operation
     WHERE (source_node = v_id OR target_node = v_id)
       AND confirmed_stage <> 'complete';
    RETURN QUERY SELECT 'unfinished_scale_operations'::text, v_n = 0,
        format('%s coordinator-local scale operation(s) involving this node are not marked complete; inspect live state and resume them first', v_n);
    -- A clean route does not prove the target is physically empty. Ask the
    -- node itself about group, shard identity and replay leftovers.
    v_res := partdist.node_exec(v_id,
        'SELECT (SELECT count(*) FROM partdist.raft_group WHERE group_id > 0)::text || ''|'' || '
        '(SELECT count(*) FROM partdist.shard_identity)::text || ''|'' || '
        '(SELECT count(*) FROM partdist.replay_status())::text || ''|'' || '
        '(SELECT count(*) FROM partdist.follower_partition_map)::text', false);
    IF v_res IS NULL OR v_res !~ '^[0-9]+[|][0-9]+[|][0-9]+[|][0-9]+$' THEN
        RETURN QUERY SELECT 'target_local_replicas'::text, false,
            'cannot inspect local data groups, shard identities, replay slots and follower mappings on target'::text;
    ELSE
        RETURN QUERY SELECT 'target_local_replicas'::text, v_res = '0|0|0|0',
            format('remaining data groups|shard identities|replay slots|follower mappings = %s', v_res);
    END IF;
    v_res := partdist.node_exec(v_id,
        'SELECT count(*) FROM pg_catalog.pg_dist_shard s '
        'WHERE pg_catalog.to_regclass(pg_catalog.shard_name(s.logicalrelid,s.shardid)) IS NOT NULL',
        false);
    RETURN QUERY SELECT 'target_physical_shard_tables'::text,
        coalesce(v_res ~ '^[0-9]+$', false) AND v_res = '0',
        CASE WHEN v_res ~ '^[0-9]+$'
             THEN format('%s local physical shard tables remain; a clean identity/map alone is insufficient to declare this node drained', v_res)
             ELSE 'cannot inspect target physical shard tables; do not shrink or delete local data' END;
    v_res := partdist.node_exec(v_id,
        'SELECT count(*) FROM pg_catalog.pg_ls_dir(''pg_parwal'', true, false) f '
        'WHERE f ~ ''^[0-9]+$''', false);
    RETURN QUERY SELECT 'target_parwal_directories'::text,
        coalesce(v_res ~ '^[0-9]+$', false) AND v_res = '0',
        CASE WHEN v_res ~ '^[0-9]+$'
             THEN format('%s numeric ParWAL shard directories remain; inspect recovery history before decommissioning the node', v_res)
             ELSE 'cannot inspect target ParWAL shard directories; preserve data and do not shrink' END;
    v_res := partdist.node_exec(v_id,
        'SELECT count(*) FROM pg_catalog.pg_ls_dir(''.'') f WHERE f ~ ''^pg_raft_hardstate[.][1-9][0-9]*$''',
        false);
    RETURN QUERY SELECT 'target_data_hardstate'::text,
        coalesce(v_res ~ '^[0-9]+$', false) AND v_res = '0',
        CASE WHEN v_res ~ '^[0-9]+$'
             THEN format('%s data-group hardstate files remain; nonzero history requires verified local retirement evidence and must not be manually purged', v_res)
             ELSE 'cannot inspect data-group hardstate files on target' END;

    -- Ask every registered node, not only the target, about persisted groups.
    -- A failed probe is a blocker, never interpreted as zero.
    FOR r IN SELECT node_id,hostname,port FROM partdist.node_map ORDER BY node_id LOOP
        v_res := NULL; v_error := NULL;
        BEGIN
            v_res := partdist.node_exec(r.node_id, format(
                'SELECT count(*) FROM partdist.raft_group WHERE group_id > 0 AND %s = ANY(members)', v_id));
        EXCEPTION WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS v_error = MESSAGE_TEXT;
        END;
        IF v_res IS NULL OR v_res !~ '^[0-9]+$' THEN
            RETURN QUERY SELECT format('node_%s_raft_groups',r.node_id), false,
                format('cannot inspect %s:%s: %s',r.hostname,r.port,coalesce(v_error,'no result'));
        ELSE
            RETURN QUERY SELECT format('node_%s_raft_groups',r.node_id), v_res::bigint=0,
                format('%s persisted data groups on %s:%s still include node %s',v_res,r.hostname,r.port,v_id);
        END IF;
        v_res := NULL; v_error := NULL;
        BEGIN
            v_res := partdist.node_exec(r.node_id,
                'SELECT (SELECT count(*) FROM pg_catalog.pg_prepared_xacts)::text || '','' || partdist.dtx_pending_count()::text');
        EXCEPTION WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS v_error = MESSAGE_TEXT;
        END;
        IF v_res IS NULL OR split_part(v_res, ',', 1) !~ '^[0-9]+$' OR split_part(v_res, ',', 2) !~ '^[0-9]+$' THEN
            RETURN QUERY SELECT format('node_%s_transactions',r.node_id), false,
                format('cannot inspect prepared and pending transactions on %s:%s: %s',r.hostname,r.port,coalesce(v_error,'invalid or empty result'));
        ELSE
            RETURN QUERY SELECT format('node_%s_transactions',r.node_id),
                split_part(v_res, ',', 1)::bigint = 0 AND split_part(v_res, ',', 2)::bigint = 0,
                format('%s prepared transactions, %s pending entries on %s:%s (cluster-wide drain required)',
                       split_part(v_res, ',', 1), split_part(v_res, ',', 2), r.hostname, r.port);
        END IF;
    END LOOP;
    RETURN QUERY SELECT 'control_group_removal_supported'::text, false,
        'control-group learner removal, joint transition, final commit and durable retry are not implemented and verified'::text;
END $fn$;

CREATE OR REPLACE FUNCTION shardpg.remove_node(p_host text, p_port integer)
RETURNS text LANGUAGE plpgsql AS $fn$
BEGIN
    RAISE EXCEPTION USING ERRCODE='0A000',
        MESSAGE='safe control-group node removal is not implemented',
        HINT='Run shardpg.remove_node_check(host, port) for blockers. Do not remove only the Citus or node_map entry.';
END $fn$;

-- Observe the exact colocated bucket and target without changing it. Existing
-- unrelated shards on the target are expected; an existing copy of the same
-- shard requires a matching operation history and fresh recovery checks.
CREATE OR REPLACE FUNCTION shardpg.move_replica_check(
    p_shard text, p_from_host text, p_from_port integer, p_to_host text, p_to_port integer)
RETURNS TABLE(check_name text, ok boolean, detail text) LANGUAGE plpgsql AS $fn$
DECLARE
    b record;
    v_from integer;
    v_to integer;
    v_coord integer := current_setting('pg_raft.coordinator_node_id')::integer;
    v_op_key text;
    v_raw text;
    v_count bigint;
    v_leader integer;
    v_members integer[];
    v_registered integer[];
    v_capable boolean;
    v_journal partdist.scale_operation%ROWTYPE;
    v_target_identity text;
    v_baseline jsonb;
    sid bigint;
    r record;
BEGIN
    IF NOT coalesce(pg_catalog.citus_is_coordinator(), false) THEN
        RETURN QUERY SELECT 'coordinator'::text, false,
            'connect to the Citus coordinator; the management client may run on any host'::text;
        RETURN;
    END IF;
    IF p_shard IS NULL OR p_shard = '' OR p_from_host IS NULL OR p_to_host IS NULL
       OR p_from_host !~ '^[A-Za-z0-9_.-]+$' OR p_to_host !~ '^[A-Za-z0-9_.-]+$'
       OR p_from_port IS NULL OR p_to_port IS NULL
       OR p_from_port NOT BETWEEN 1 AND 65535 OR p_to_port NOT BETWEEN 1 AND 65535
       OR (p_from_host, p_from_port) = (p_to_host, p_to_port) THEN
        RETURN QUERY SELECT 'arguments'::text, false,
            'invalid shard name or source/target host and port pair'::text;
        RETURN;
    END IF;
    SELECT * INTO b FROM partdist.colocated_bucket(p_shard);
    IF b.sids IS NULL OR cardinality(b.sids) = 0 THEN
        RETURN QUERY SELECT 'bucket'::text, false, format('shard %s does not name a colocated bucket', p_shard);
        RETURN;
    END IF;
    SELECT count(*), min(node_id) INTO v_count, v_from FROM partdist.node_map
     WHERE hostname = p_from_host AND port = p_from_port AND status = 'active';
    IF v_count <> 1 THEN
        RETURN QUERY SELECT 'source_endpoint'::text, false,
            format('source %s:%s has %s active node_map registration(s); require exactly one',
                   p_from_host, p_from_port, v_count);
        RETURN;
    END IF;
    SELECT count(*), min(node_id) INTO v_count, v_to FROM partdist.node_map
     WHERE hostname = p_to_host AND port = p_to_port AND status = 'active';
    IF v_count <> 1 THEN
        RETURN QUERY SELECT 'target_endpoint'::text, false,
            format('target %s:%s has %s active node_map registration(s); require exactly one',
                   p_to_host, p_to_port, v_count);
        RETURN;
    END IF;
    IF v_from = v_to OR v_from = v_coord OR v_to = v_coord THEN
        RETURN QUERY SELECT 'workers'::text, false,
            'source and target endpoints must identify distinct active workers, not the coordinator'::text;
        RETURN;
    END IF;
    RETURN QUERY SELECT 'workers'::text, true,
        format('source node %s; target node %s; %s colocated shards', v_from, v_to, cardinality(b.sids));
    SELECT count(*) INTO v_count FROM pg_catalog.pg_dist_node
     WHERE nodename = p_to_host AND nodeport = p_to_port
       AND noderole = 'primary' AND isactive;
    RETURN QUERY SELECT 'target_citus'::text, v_count = 1,
        format('%s active Citus primary registration(s) for target %s:%s',
               v_count, p_to_host, p_to_port);
    v_op_key := format('move:%s:%s:%s:%s', b.colocationid, b.minv, v_from, v_to);
    SELECT * INTO v_journal FROM partdist.scale_operation WHERE operation_key = v_op_key;
    RETURN QUERY SELECT 'operation_journal'::text, true,
        CASE WHEN v_journal.operation_key IS NULL
             THEN format('no prior operation record; key %s', v_op_key)
             ELSE format('key %s; confirmed=%s attempted=%s outcome=%s; journal is not a cleanup proof',
                         v_op_key, v_journal.confirmed_stage, v_journal.attempted_stage, v_journal.outcome) END;
    v_raw := partdist.node_exec(v_to, format(
        'SELECT count(*) FROM partdist.shard_identity WHERE global_shard_id <> ALL (%L::bigint[])',
        b.sids), false);
    RETURN QUERY SELECT 'target_other_shards'::text, coalesce(v_raw ~ '^[0-9]+$', false),
        CASE WHEN v_raw ~ '^[0-9]+$'
             THEN format('target has %s other registered shard identities; verify their physical tables and business data before and after migration', v_raw)
             ELSE 'cannot inspect preexisting target shards; check connectivity and shard_identity' END;
    v_raw := partdist.node_exec(v_to, format(
        'SELECT count(*)::text || ''|'' || '
        '(SELECT count(*) FROM unnest(%L::bigint[]) AS x(sid) '
        ' WHERE NOT EXISTS(SELECT 1 FROM partdist.raft_group g WHERE g.group_id=x.sid))::text || ''|'' || '
        'current_setting(''pg_raft.max_groups'',true) '
        'FROM partdist.raft_group WHERE group_id > 0', b.sids), false);
    RETURN QUERY SELECT 'target_group_capacity'::text,
        CASE WHEN coalesce(v_raw,'') ~ '^[0-9]+[|][0-9]+[|][0-9]+$'
             THEN split_part(v_raw, '|', 1)::integer + split_part(v_raw, '|', 2)::integer + 1
                    <= split_part(v_raw, '|', 3)::integer
             ELSE false END,
        CASE WHEN v_raw IS NULL THEN 'cannot inspect target Raft group capacity'
             ELSE format('target data groups|missing bucket groups|max_groups = %s; includes one control group', v_raw) END;
    FOREACH sid IN ARRAY b.sids LOOP
        SELECT ARRAY[primary_node] || secondary_nodes INTO v_registered
          FROM partdist.partition_map WHERE partition_id = sid::oid;
        RETURN QUERY SELECT format('shard_%s_route', sid),
            v_registered IS NOT NULL AND
                (v_to = ANY(v_registered) OR v_from = ANY(v_registered)),
            format('control placement=%s; source=%s target=%s', coalesce(v_registered::text,'<missing>'),
                   v_from, v_to);
        v_leader := partdist.group_leader_now(sid, ARRAY[v_to]);
        v_raw := CASE WHEN v_leader IS NULL THEN NULL ELSE
            partdist.node_exec(v_leader, format(
                'SELECT members::text FROM partdist.raft_group WHERE group_id = %s AND cardinality(members) > 0',
                sid), false) END;
        BEGIN
            v_members := v_raw::integer[];
        EXCEPTION WHEN OTHERS THEN
            v_members := NULL;
        END;
        RETURN QUERY SELECT format('shard_%s_raft', sid), v_members IS NOT NULL,
            CASE WHEN v_members IS NULL THEN 'cannot inspect current leader persisted member set; do not infer it from partition_map'
                 ELSE format('leader %s persisted members=%s; confirmation and learner state need separate proof',
                             v_leader, v_members) END;
        v_raw := CASE WHEN v_leader IS NULL THEN NULL ELSE
            partdist.node_exec(v_leader, format(
                'SELECT pg_catalog.pg_total_relation_size(local_oid)::text || ''|'' || '
                'current_setting(''pg_partdist.fileset_exclusive_baseline_max_blocks'', true) || ''|'' || '
                'current_setting(''block_size'') '
                'FROM partdist.shard_identity WHERE global_shard_id = %s', sid), false) END;
        RETURN QUERY SELECT format('shard_%s_baseline_lock_budget', sid),
            CASE WHEN coalesce(v_raw, '') ~ '^[0-9]+[|][0-9]+[|][0-9]+$'
                 THEN split_part(v_raw, '|', 1)::bigint <=
                      split_part(v_raw, '|', 2)::bigint * split_part(v_raw, '|', 3)::bigint
                 ELSE false END,
            CASE WHEN coalesce(v_raw, '') ~ '^[0-9]+[|][0-9]+[|][0-9]+$'
                 THEN format('leader %s bytes|exclusive baseline max blocks|block size = %s; baseline waits up to 30 seconds for AccessExclusiveLock, then blocks all shard reads/writes until its independent statement ends (no hold-duration bound)',
                             v_leader, v_raw)
                 ELSE 'cannot inspect source physical size and exclusive baseline limit; preserve source and do not start migration' END;
        v_raw := partdist.node_exec(v_to, format(
            'SELECT (SELECT count(*) FROM partdist.shard_identity WHERE global_shard_id = %1$s)::text '
            '|| ''|'' || (SELECT count(*) FROM pg_catalog.pg_dist_shard s '
            'WHERE s.shardid = %1$s AND pg_catalog.to_regclass(pg_catalog.shard_name(s.logicalrelid,s.shardid)) IS NOT NULL)::text',
            sid), false);
        v_target_identity := v_raw;
        RETURN QUERY SELECT format('shard_%s_target_identity', sid),
            v_raw = '0|0',
            CASE WHEN v_raw = '0|0' THEN 'target has no same-shard identity or physical table; other shards are untouched'
                 WHEN v_raw = '1|1' AND v_journal.operation_key IS NOT NULL
                     THEN 'same-shard target exists after a recorded attempt; journal is not proof. Verify baseline, ParWAL and Raft through the recovery stage before resume'
                 WHEN v_raw = '1|1' THEN 'same-shard target already exists without operation history; refuse automatic overwrite'
                 ELSE format('cannot verify target same-shard identity and physical table agree (identity|table=%s)', coalesce(v_raw,'<unknown>')) END;
        v_baseline := NULL;
        IF v_target_identity = '1|1' THEN
            v_raw := partdist.node_exec(v_to, format(
                'SELECT partdist.shard_baseline_status(local_oid)::text '
                'FROM partdist.shard_identity WHERE global_shard_id = %s', sid), false);
            BEGIN
                v_baseline := v_raw::jsonb;
            EXCEPTION WHEN OTHERS THEN
                v_baseline := NULL;
            END;
        END IF;
        RETURN QUERY SELECT format('shard_%s_target_baseline', sid),
            CASE WHEN v_target_identity = '0|0' THEN true
                 ELSE coalesce(v_baseline->>'baseline_durable' = 'true', false) END,
            CASE WHEN v_target_identity = '0|0'
                    THEN 'no target copy yet; require a new durable baseline after learner provisioning'
                 WHEN v_baseline IS NULL
                    THEN 'cannot read target durable baseline marker or apply checkpoint; retain source copy'
                 ELSE format('target baseline state=%s base=%s end=%s checkpoint=%s; restart and compare this operation''s baseline ID before cleanup',
                             v_baseline->>'state', v_baseline->>'base_plsn',
                             v_baseline->>'end_plsn', v_baseline->>'checkpoint_durable') END;
        v_raw := partdist.node_exec(v_from, format(
            'SELECT (SELECT count(*) FROM partdist.shard_identity WHERE global_shard_id = %1$s)::text '
            '|| ''|'' || (SELECT count(*) FROM pg_catalog.pg_dist_shard s '
            'WHERE s.shardid = %1$s AND pg_catalog.to_regclass(pg_catalog.shard_name(s.logicalrelid,s.shardid)) IS NOT NULL)::text',
            sid), false);
        RETURN QUERY SELECT format('shard_%s_source_identity', sid),
            v_raw = '1|1',
            CASE WHEN v_raw = '1|1' THEN 'source still has a physical shard and identity; retain it until target is restart-verified'
                 WHEN v_raw = '0|0' THEN 'source has no shard; the local journal cannot certify cleanup. Verify committed membership, current route, target restart recovery and a persistent retirement record before treating this as completed'
                 ELSE format('source shard identity and physical table disagree (identity|table=%s)', coalesce(v_raw,'<unknown>')) END;
        BEGIN
            v_capable := to_regprocedure('partdist.pg_raft_group_membership_change_supported(bigint)') IS NOT NULL
                         AND partdist.pg_raft_group_membership_change_supported(sid);
        EXCEPTION WHEN OTHERS THEN
            v_capable := false;
        END;
        RETURN QUERY SELECT format('shard_%s_membership', sid), v_capable IS TRUE,
            CASE WHEN v_capable THEN 'Raft reports membership-change support; still require learner and durable proof'
                 ELSE 'safe Raft membership change is unavailable for this shard' END;
    END LOOP;
    FOR r IN SELECT node_id FROM partdist.node_map WHERE status = 'active' ORDER BY node_id LOOP
        v_raw := partdist.node_exec(r.node_id,
            'SELECT (SELECT count(*) FROM pg_catalog.pg_prepared_xacts)::text || '','' || partdist.dtx_pending_count()::text',
            false);
        RETURN QUERY SELECT format('node_%s_transactions', r.node_id),
            v_raw = '0,0',
            CASE WHEN v_raw IS NULL THEN 'cannot inspect native prepared and VACU pending transactions'
                 ELSE format('native prepared / VACU pending = %s; drain before moving a replica', v_raw) END;
    END LOOP;
END $fn$;

-- Compatibility overload: only resolve ports when each names one active
-- endpoint. Different hosts may reuse ports through the five-argument API.
CREATE OR REPLACE FUNCTION shardpg.move_replica_check(
    p_shard text, p_from_port integer, p_to_port integer)
RETURNS TABLE(check_name text, ok boolean, detail text) LANGUAGE plpgsql AS $fn$
DECLARE
    v_from_host text;
    v_to_host text;
    v_from_count bigint;
    v_to_count bigint;
BEGIN
    IF p_from_port IS NULL OR p_to_port IS NULL OR p_from_port NOT BETWEEN 1 AND 65535
       OR p_to_port NOT BETWEEN 1 AND 65535 OR p_from_port = p_to_port THEN
        RETURN QUERY SELECT 'arguments'::text, false,
            'legacy port-only source/target ports are invalid or identical; use host+port endpoints'::text;
        RETURN;
    END IF;
    SELECT count(*), min(hostname) INTO v_from_count, v_from_host
      FROM partdist.node_map WHERE port = p_from_port AND status = 'active';
    SELECT count(*), min(hostname) INTO v_to_count, v_to_host
      FROM partdist.node_map WHERE port = p_to_port AND status = 'active';
    IF v_from_count <> 1 OR v_to_count <> 1 THEN
        RETURN QUERY SELECT 'legacy_port_ambiguity'::text, false,
            format('source port %s matches %s active node(s); target port %s matches %s. '
                   'Specify both hosts with move_replica_check(shard, from_host, from_port, to_host, to_port).',
                   p_from_port, v_from_count, p_to_port, v_to_count);
        RETURN;
    END IF;
    RETURN QUERY SELECT * FROM shardpg.move_replica_check(
        p_shard, v_from_host, p_from_port, v_to_host, p_to_port);
END $fn$;

CREATE OR REPLACE FUNCTION shardpg.move_replica(
    p_shard text, p_from_host text, p_from_port integer, p_to_host text, p_to_port integer)
RETURNS TABLE (step text, detail text, secs integer) LANGUAGE plpgsql AS $fn$
DECLARE
    t0        timestamptz := clock_timestamp();
    ts        timestamptz;
    b         record;
    v_from    integer;
    v_to      integer;
    v_coord   integer := current_setting('pg_raft.coordinator_node_id')::integer;
    v_endpoint_count bigint;
    sid       bigint;
    k         integer;
    i         integer;
    v_members integer[];
    v_common  integer[];
    v_leader  integer;
    v_res     text;
    v_need    bigint[] := '{}';
    v_pending integer;
    v_newp    integer;
    v_g0      integer;
    v_idx     bigint;
    v_error   text;
    v_capable boolean;
    v_note    timestamptz;
    v_left    text;
    v_raft    integer[];
    v_done    boolean := true;
    v_route_key text;
    v_route_payload jsonb;
    v_route_ticket jsonb;
    v_route_primary integer;
    v_route_term bigint;
    v_route_secondaries integer[];
    v_unverified text;
    v_remote text;
    r record;
BEGIN
    IF NOT coalesce(pg_catalog.citus_is_coordinator(), false) THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'move_replica must be called on the Citus coordinator',
            HINT = 'Connect to the coordinator database and retry.';
    END IF;
    IF p_from_host IS NULL OR p_to_host IS NULL
       OR p_from_host !~ '^[A-Za-z0-9_.-]+$' OR p_to_host !~ '^[A-Za-z0-9_.-]+$'
       OR p_from_port IS NULL OR p_to_port IS NULL
       OR p_from_port NOT BETWEEN 1 AND 65535 OR p_to_port NOT BETWEEN 1 AND 65535
       OR (p_from_host, p_from_port) = (p_to_host, p_to_port) THEN
        RAISE EXCEPTION USING ERRCODE = '22023',
            MESSAGE = 'source and target must be distinct valid host+port endpoints';
    END IF;
    SELECT * INTO b FROM partdist.colocated_bucket(p_shard);
    IF b.sids IS NULL THEN
        RAISE EXCEPTION '找不到分片 %（用 shardpg.shards 里的 shard_name）', p_shard;
    END IF;
    -- Protect the membership snapshot, not only the later mutations.
    PERFORM pg_catalog.pg_advisory_xact_lock(b.colocationid, b.minv);
    SELECT count(*), min(node_id) INTO v_endpoint_count, v_from FROM partdist.node_map
     WHERE hostname = p_from_host AND port = p_from_port AND status = 'active';
    IF v_endpoint_count <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('source endpoint %s:%s has %s active node_map registration(s)',
                             p_from_host, p_from_port, v_endpoint_count),
            HINT = 'Require exactly one active node ID for the source host and port.';
    END IF;
    SELECT count(*), min(node_id) INTO v_endpoint_count, v_to FROM partdist.node_map
     WHERE hostname = p_to_host AND port = p_to_port AND status = 'active';
    IF v_endpoint_count <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('target endpoint %s:%s has %s active node_map registration(s)',
                             p_to_host, p_to_port, v_endpoint_count),
            HINT = 'Require exactly one active node ID for the target host and port.';
    END IF;
    IF v_from = v_to THEN
        RAISE EXCEPTION USING ERRCODE = '22023',
            MESSAGE = 'source and target endpoints resolve to the same node';
    END IF;
    IF v_to = v_coord OR v_from = v_coord THEN
        RAISE EXCEPTION 'master 不存数据';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_dist_node
                    WHERE nodename = p_to_host AND nodeport = p_to_port
                      AND noderole = 'primary' AND isactive) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('target %s:%s is not an active Citus worker', p_to_host, p_to_port),
            HINT = 'Complete and verify add_node before moving a replica.';
    END IF;
    FOREACH sid IN ARRAY b.sids LOOP
        SELECT ARRAY[primary_node] || secondary_nodes INTO v_members FROM partdist.partition_map WHERE partition_id = sid::oid;
        IF v_members IS NULL OR cardinality(v_members) = 0 OR v_members[1] IS NULL OR v_members[1] <= 0 THEN
            RAISE EXCEPTION '分片 % 没有主从登记（不是 Raft 管理的表）', sid;
        END IF;
        v_raft := partdist.group_raft_members(sid, ARRAY[v_to]);
        IF v_from = ANY (v_members) OR v_from = ANY (v_raft) OR NOT v_to = ANY (v_members) THEN
            v_done := false;            -- membership OR control registration is incomplete
        END IF;
        IF NOT v_from = ANY (v_members) AND NOT v_from = ANY (v_raft) AND NOT v_to = ANY (v_raft) THEN
            RAISE EXCEPTION '%（:%）上没有分片 % 的副本', shardpg.node_name(v_from), p_from_port, sid;
        END IF;
        IF v_to = ANY (v_members) AND v_from = ANY (v_members) AND v_from = ANY (v_raft) THEN
            RAISE EXCEPTION '%（:%）上已经有分片 % 的副本', shardpg.node_name(v_to), p_to_port, sid;
        END IF;
        v_common := CASE WHEN v_common IS NULL THEN v_members
                         ELSE ARRAY(SELECT unnest(v_common) INTERSECT SELECT unnest(v_members)) END;
    END LOOP;
    -- Membership mutation is currently fenced until quorum counting,
    -- concurrent configuration changes and crash recovery are safe.  Check
    -- before creating a target group, emitting a baseline or taking holds.
    -- Completed-move cleanup is fenced separately below.
    IF NOT v_done THEN
        IF to_regprocedure('partdist.pg_raft_group_membership_change_supported(bigint)') IS NULL THEN
            RAISE EXCEPTION USING ERRCODE = '0A000',
                MESSAGE = 'safe Raft membership change capability is unavailable',
                HINT = 'Deploy the matching pg_raft binary and SQL. Do not start a replica move while membership safety is unverified.';
        END IF;
        FOREACH sid IN ARRAY b.sids LOOP
            BEGIN
                v_capable := partdist.pg_raft_group_membership_change_supported(sid);
            EXCEPTION WHEN OTHERS THEN
                RAISE EXCEPTION USING ERRCODE = '0A000',
                    MESSAGE = format('cannot verify safe membership change support for shard %s', sid),
                    HINT = 'No target group or baseline was created; inspect the pg_raft installation.';
            END;
            IF v_capable IS DISTINCT FROM true THEN
                RAISE EXCEPTION USING ERRCODE = '0A000',
                    MESSAGE = format('safe Raft membership change is not supported for shard %s', sid),
                    HINT = 'No target group or baseline was created. Replica moves require a validated membership protocol.';
            END IF;
        END LOOP;
    END IF;
    -- Even a previously completed membership change does not prove that the
    -- destination still has an intact, caught-up copy.  The old protocol can
    -- leave ambiguous state after a crash, and deleting the source in that
    -- situation can destroy the last recoverable copy.  Keep this independent
    -- fence even if membership support is enabled in a future build; remove it
    -- only after destination durability and cleanup recovery are validated.
    RAISE EXCEPTION USING ERRCODE = '0A000',
        MESSAGE = 'replica migration and source cleanup are disabled pending destination durability verification',
        HINT = 'No hold, target group, baseline, membership change or source cleanup was started by this call. Preserve existing copies and inspect the migration state.';
    -- 挡住共置对齐（P7-N94）：迁移期间这一段的主由本函数安排
    step := 'check'; secs := 0;
    detail := format('%s colocated shards of one hash range (%s): move a replica from %s (:%s) to %s (:%s)%s',
                     cardinality(b.sids), array_to_string(b.names, ', '),
                     shardpg.node_name(v_from), p_from_port, shardpg.node_name(v_to), p_to_port,
                     CASE WHEN v_done THEN ' -- already moved, only the cleanup is left' ELSE '' END);
    RETURN NEXT;

    -- 迁移期间这些组暂停自动重供（归队扫尾 / P7-N25）：新成员由本函数供副本，别人再插一脚就是重复基线，
    -- 而移出源节点时那条重复基线会半途失败、在新节点上留下收不了尾的"基线半程"。结束（或出错）时撤销
    PERFORM partdist.reprovision_hold_set(b.sids, true, format('move_replica %s→%s', v_from, v_to));
    BEGIN

    IF NOT v_done THEN
    -- ① 新节点入组：先在新节点上建组（成员 = 现有成员 + 它），再由 leader 走 Raft 日志加成员（一次一个）
    ts := clock_timestamp();
    FOREACH sid IN ARRAY b.sids LOOP
        v_raft := partdist.group_raft_members(sid, ARRAY[v_to]);
        CONTINUE WHEN v_to = ANY (v_raft);          -- 上次已经加进去了
        PERFORM partdist.node_exec(v_to, format('SELECT partdist.pg_raft_group_create(%s, %L::integer[])', sid, v_raft || v_to));
        PERFORM partdist.group_change_member(sid, v_to, true);
    END LOOP;
    step := 'add member'; secs := round(extract(epoch FROM clock_timestamp() - ts));
    detail := format('%s Raft groups each add member %s (membership changes go through the Raft log, one at a time; verify actual membership and quorum for each group)',
                     cardinality(b.sids), shardpg.node_name(v_to));
    RETURN NEXT;

    -- ② 供副本：leader 先到新节点建副本表，再发物理基线（经 Raft 复制），配回放位置、arm
    ts := clock_timestamp();
    FOREACH sid IN ARRAY b.sids LOOP
        v_leader := partdist.group_leader_now(sid, ARRAY[v_to]);
        IF v_leader IS NULL THEN
            RAISE EXCEPTION '分片 % 现在没有主（正在选举？），稍后重试', sid;
        END IF;
        IF NOT partdist.node_replica_ready(v_to, sid, 0) THEN
            v_note := clock_timestamp();
            v_res := partdist.node_exec(v_leader, format('SELECT partdist.provision_shard_replica(%s, %s)', sid, v_to));
            IF v_res NOT LIKE 'shard=%' THEN
                RAISE EXCEPTION '分片 % 供副本失败：%', sid, v_res;
            END IF;
            RAISE LOG 'move_replica: 分片 % 在节点 % 上供副本用了 % s（leader 节点 %）', sid, v_to,
                round(extract(epoch FROM clock_timestamp() - v_note), 1), v_leader;
        END IF;
        v_need := v_need || partdist.node_group_status(v_leader, sid, 'last_log_index')::bigint;
    END LOOP;
    -- ③ 等新副本收齐：日志追到基线之后、回放槽位 armed（主的追平通道每 5 s 补发一批），
    --    再在新节点上预热回放到已提交位点：基线收尾、索引不是空壳，这份副本才真能顶上
    v_note := clock_timestamp();
    FOR i IN 1..300 LOOP
        v_pending := 0;
        v_left := NULL;                 -- 还没好的分片各自卡在哪（P7-N116：原来只报最后一个分片的状态）
        FOR k IN 1..cardinality(b.sids) LOOP
            IF NOT partdist.node_replica_ready(v_to, b.sids[k], v_need[k]) THEN
                v_pending := v_pending + 1;
                v_left := concat_ws('; ', v_left, format('%s: log not caught up (%s at %s, needs %s)', b.names[k],
                    shardpg.node_name(v_to),
                    coalesce(nullif(partdist.node_group_status(v_to, b.sids[k], 'last_log_index'), ''), '?'),
                    v_need[k]));
            ELSE
                v_res := partdist.node_replica_warm(v_to, b.sids[k]);
                IF v_res <> 'ready' THEN
                    v_pending := v_pending + 1;
                    v_left := concat_ws('; ', v_left, format('%s: %s', b.names[k], v_res));
                END IF;
            END IF;
        END LOOP;
        EXIT WHEN v_pending = 0;
        IF clock_timestamp() - v_note > interval '15 seconds' THEN
            RAISE NOTICE 'waiting for the new replica to catch up: % shard(s) left (% s so far; %)', v_pending,
                round(extract(epoch FROM clock_timestamp() - ts)), v_left;
            v_note := clock_timestamp();
        END IF;
        PERFORM pg_catalog.pg_sleep(2);
    END LOOP;
    IF v_pending > 0 THEN
        RAISE EXCEPTION '新副本 10 分钟内没追平（% 个分片：%）；新节点已在组里，查明原因后重跑本函数会接着做', v_pending, v_left;
    END IF;
    step := 'provision, catch up'; secs := round(extract(epoch FROM clock_timestamp() - ts));
    detail := 'the new replica got a physical baseline plus the log after it, and was warmed up by replay: ready to take over';
    RETURN NEXT;

    -- ④ 源节点若是主，先把这一段的主切到另一个老成员（共置分片一起切）
    IF EXISTS (SELECT 1 FROM partdist.partition_map WHERE partition_id::bigint = ANY (b.sids) AND primary_node = v_from) THEN
        ts := clock_timestamp();
        SELECT min(x) INTO v_newp FROM unnest(v_common) x WHERE x NOT IN (v_from, v_to, v_coord);
        IF v_newp IS NULL THEN
            v_newp := v_to;
        END IF;
        -- 被拉下来的旧主本来会被新主自动重供成副本（P7-N25）；迁移期间暂停自动重供，它马上就被移出
        v_res := partdist.move_bucket_primary(b.sids, v_newp, 180);
        step := 'move primary'; secs := round(extract(epoch FROM clock_timestamp() - ts));
        detail := format('the source node was the primary, moved the primary to %s first: %s', shardpg.node_name(v_newp), v_res);
        RETURN NEXT;
    END IF;

    -- ⑤ 源副本出组（成员变更走日志）
    ts := clock_timestamp();
    FOREACH sid IN ARRAY b.sids LOOP
        CONTINUE WHEN NOT v_from = ANY (partdist.group_raft_members(sid, ARRAY[v_to]));
        PERFORM partdist.group_change_member(sid, v_from, false, ARRAY[v_to]);
    END LOOP;
    -- ⑥ 控制面改登记的从副本集（主、任期不变）
    FOREACH sid IN ARRAY b.sids LOOP
        SELECT m.primary_node, m.primary_term,
               ARRAY(SELECT DISTINCT x FROM unnest(m.secondary_nodes || v_to) x
                      WHERE x NOT IN (v_from, m.primary_node) ORDER BY x)
          INTO v_route_primary, v_route_term, v_route_secondaries
          FROM partdist.partition_map m WHERE m.partition_id = sid::oid;
        IF v_route_primary IS NULL OR v_route_primary <= 0 OR v_route_term IS NULL THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot observe a valid control route for shard %s', sid),
                HINT = 'Source cleanup was not attempted; inspect partition_map and the current leader.';
        END IF;
        v_route_payload := jsonb_build_object('partition_id', sid,
            'primary_term', v_route_term, 'secondary_nodes', to_jsonb(v_route_secondaries));
        v_route_key := format('replica-route:%s:%s', sid, md5(v_route_payload::text));
        FOR i IN 1..20 LOOP
            SELECT leader_node_id INTO v_g0 FROM partdist.pg_raft_group_status() WHERE group_id = 0;
            EXIT WHEN coalesce(v_g0, 0) > 0;
            PERFORM pg_catalog.pg_sleep(1);
        END LOOP;
        IF coalesce(v_g0, 0) <= 0 THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = 'control group has no leader for route change';
        END IF;
        v_route_ticket := partdist.control_proposal_reserve_remote(
            v_route_key, 'OP_PARTITION_SECONDARIES', v_route_payload);
        v_idx := 0;
        IF v_route_ticket->>'fresh' = 'true' THEN
            BEGIN
                v_remote := partdist.node_exec(v_g0, format(
                    'SELECT partdist.pg_raft_group_propose(0, ''OP_PARTITION_SECONDARIES'', %L)',
                    v_route_payload::text));
            EXCEPTION WHEN OTHERS THEN
                v_remote := NULL;
            END;
            IF coalesce(v_remote ~ '^[1-9][0-9]*$', false) THEN
                v_idx := v_remote::bigint;
                PERFORM partdist.control_proposal_observe_remote(
                    v_route_key, 'OP_PARTITION_SECONDARIES', v_route_payload, v_idx, false);
            END IF;
        ELSE
            v_remote := v_route_ticket->>'journal_index';
            IF coalesce(v_remote ~ '^[1-9][0-9]*$', false) THEN
                v_idx := v_remote::bigint;
            END IF;
        END IF;
        IF v_idx <= 0 THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('control-plane route proposal outcome is unknown for shard %s', sid),
                DETAIL = format('intent key=%s; no committed index is recorded', v_route_key),
                HINT = 'Source cleanup was not attempted. Inspect the durable control log and intent; repeating the move will not append this proposal again.';
        END IF;
        FOR i IN 1..30 LOOP
            v_unverified := NULL;
            FOR r IN SELECT node_id, hostname, port FROM partdist.node_map
                      WHERE status = 'active' ORDER BY node_id LOOP
                v_remote := partdist.addr_exec(r.hostname, r.port, format(
                    'SELECT (EXISTS (SELECT 1 FROM partdist.pg_raft_group_status() WHERE group_id = 0 AND last_applied >= %s) '
                    'AND (SELECT count(*) FROM partdist.partition_map WHERE partition_id = %s::oid '
                    'AND primary_node = %s AND primary_term = %s AND secondary_nodes = %L::integer[]) = 1)::text',
                    v_idx, sid, v_route_primary, v_route_term, v_route_secondaries), false);
                IF v_remote IS DISTINCT FROM 'true' THEN
                    v_unverified := concat_ws(',', v_unverified, r.node_id::text);
                END IF;
            END LOOP;
            EXIT WHEN v_unverified IS NULL;
            PERFORM pg_catalog.pg_sleep(1);
        END LOOP;
        IF v_unverified IS NOT NULL THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('control route for shard %s is committed but its SQL projection is pending', sid),
                DETAIL = format('control index=%s; unverified node IDs=%s', v_idx, v_unverified),
                HINT = 'Source cleanup was not attempted. Check group-0 last_applied and the exact route on each node before retrying.';
        END IF;
        PERFORM partdist.control_proposal_observe_remote(
            v_route_key, 'OP_PARTITION_SECONDARIES', v_route_payload, v_idx, true,
            jsonb_build_object('shard', sid, 'control_index', v_idx,
                               'primary_node', v_route_primary, 'secondary_nodes', v_route_secondaries));
    END LOOP;
    FOR i IN 1..30 LOOP
        EXIT WHEN NOT EXISTS (
            SELECT 1 FROM unnest(b.sids) AS expected(sid)
            LEFT JOIN partdist.partition_map m ON m.partition_id::bigint = expected.sid
            WHERE m.partition_id IS NULL OR m.primary_node IS NULL OR m.primary_node <= 0
               OR coalesce(v_from = ANY (ARRAY[m.primary_node] || m.secondary_nodes), false)
               OR NOT coalesce(v_to = ANY (ARRAY[m.primary_node] || m.secondary_nodes), false));
        PERFORM pg_catalog.pg_sleep(1);
    END LOOP;
    IF EXISTS (
        SELECT 1 FROM unnest(b.sids) AS expected(sid)
        LEFT JOIN partdist.partition_map m ON m.partition_id::bigint = expected.sid
        WHERE m.partition_id IS NULL OR m.primary_node IS NULL OR m.primary_node <= 0
           OR coalesce(v_from = ANY (ARRAY[m.primary_node] || m.secondary_nodes), false)
           OR NOT coalesce(v_to = ANY (ARRAY[m.primary_node] || m.secondary_nodes), false)) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'control-plane replica registration did not converge',
            HINT = 'Source cleanup was not attempted. Inspect partition_map and retry after the control plane converges.';
    END IF;
    step := 'remove member'; secs := round(extract(epoch FROM clock_timestamp() - ts));
    detail := format('%s Raft groups remove member %s; the control plane now lists the replicas as %s', cardinality(b.sids), shardpg.node_name(v_from),
                     (SELECT string_agg(shardpg.node_name(nm.node_id), ',' ORDER BY nm.node_id) FROM partdist.partition_map m, partdist.node_map nm
                       WHERE m.partition_id = b.sids[1]::oid AND nm.node_id = ANY (m.secondary_nodes)));
    RETURN NEXT;

    END IF;     -- NOT v_done

    -- Even on a cleanup-only retry, require fresh evidence from the current
    -- leader and control map before deleting any source data. The ordinary
    -- group_raft_members helper intentionally falls back to partition_map;
    -- that fallback is insufficient to authorize destructive cleanup.
    FOREACH sid IN ARRAY b.sids LOOP
        IF NOT EXISTS (SELECT 1 FROM partdist.partition_map m
                        WHERE m.partition_id = sid::oid AND m.primary_node > 0
                          AND NOT coalesce(v_from = ANY (ARRAY[m.primary_node] || m.secondary_nodes), false)
                          AND coalesce(v_to = ANY (ARRAY[m.primary_node] || m.secondary_nodes), false)) THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('control-plane placement is not ready for cleanup of shard %s', sid),
                HINT = 'Source cleanup was not attempted. Inspect partition_map and retry.';
        END IF;
        v_leader := partdist.group_leader_now(sid, ARRAY[v_to]);
        IF v_leader IS NULL THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot find a leader to verify shard %s membership before cleanup', sid),
                HINT = 'Source cleanup was not attempted. Restore the shard leader and retry.';
        END IF;
        v_res := partdist.node_exec(v_leader, format(
            'SELECT members::text FROM partdist.raft_group WHERE group_id = %s AND cardinality(members) > 0', sid), false);
        IF coalesce(v_res, '') = '' THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot verify committed membership of shard %s on leader %s', sid, v_leader),
                HINT = 'Source cleanup was not attempted. Check the leader and its raft_group registration.';
        END IF;
        v_raft := v_res::integer[];
        IF v_from = ANY(v_raft) OR NOT v_to = ANY(v_raft) THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('shard %s committed membership is not ready for source cleanup', sid),
                DETAIL = format('members=%s, source=%s, target=%s', v_raft, v_from, v_to),
                HINT = 'Source cleanup was not attempted. Reconcile Raft membership and retry.';
        END IF;
    END LOOP;

    -- ⑦ 清理源节点：关回放槽、拆组（拆两遍，在途消息会把组建回来）、删副本表与各项登记
    ts := clock_timestamp();
    v_left := partdist.drop_local_replicas(v_from, b.sids, b.names);

    EXCEPTION WHEN OTHERS THEN
        PERFORM partdist.reprovision_hold_set(b.sids, false);
        RAISE;
    END;
    PERFORM partdist.reprovision_hold_set(b.sids, false);
    IF v_left IS DISTINCT FROM '0|0|0|0' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('source replica cleanup is incomplete on node %s', v_from),
            DETAIL = format('remaining groups|tables|replica entries|hardstate files: %s', coalesce(v_left, '<no result>')),
            HINT = 'Inspect the source node and rerun the same migration to continue cleanup.';
    END IF;
    step := 'clean up source'; secs := round(extract(epoch FROM clock_timestamp() - ts));
    detail := CASE WHEN v_left = '0|0|0|0'
                   THEN format('Raft groups, replica tables and replay registrations of these %s shards removed from %s', cardinality(b.sids), shardpg.node_name(v_from))
                   ELSE format('leftovers on %s (groups|tables|replica entries|hardstate files = %s): run this function again later, it will only clean up', shardpg.node_name(v_from), v_left) END;
    RETURN NEXT;

    step := 'done'; secs := round(extract(epoch FROM clock_timestamp() - t0));
    detail := (SELECT string_agg(format('%s primary %s, replicas %s', sh.shard_name, sh."primary", sh.replicas), '; ' ORDER BY sh.shard_name)
                 FROM shardpg.shards sh WHERE sh.shard_name = ANY (b.names));
    RETURN NEXT;
END $fn$;

COMMENT ON FUNCTION shardpg.move_replica(text, text, integer, text, integer) IS
    'Host+port replica migration. Membership and source cleanup remain fenced pending validated Raft and target durability protocols.';

CREATE OR REPLACE FUNCTION shardpg.move_replica(
    p_shard text, p_from_port integer, p_to_port integer)
RETURNS TABLE (step text, detail text, secs integer) LANGUAGE plpgsql AS $fn$
DECLARE
    v_from_host text;
    v_to_host text;
    v_from_count bigint;
    v_to_count bigint;
BEGIN
    IF p_from_port IS NULL OR p_to_port IS NULL OR p_from_port NOT BETWEEN 1 AND 65535
       OR p_to_port NOT BETWEEN 1 AND 65535 OR p_from_port = p_to_port THEN
        RAISE EXCEPTION USING ERRCODE = '22023',
            MESSAGE = 'legacy port-only source/target ports are invalid or identical',
            HINT = 'Use shardpg.move_replica(shard, from_host, from_port, to_host, to_port).';
    END IF;
    SELECT count(*), min(hostname) INTO v_from_count, v_from_host
      FROM partdist.node_map WHERE port = p_from_port AND status = 'active';
    SELECT count(*), min(hostname) INTO v_to_count, v_to_host
      FROM partdist.node_map WHERE port = p_to_port AND status = 'active';
    IF v_from_count <> 1 OR v_to_count <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('legacy port-only migration is ambiguous: source port %s matches %s active node(s), target port %s matches %s',
                             p_from_port, v_from_count, p_to_port, v_to_count),
            HINT = 'Specify both host names with shardpg.move_replica(shard, from_host, from_port, to_host, to_port).';
    END IF;
    RETURN QUERY SELECT * FROM shardpg.move_replica(
        p_shard, v_from_host, p_from_port, v_to_host, p_to_port);
END $fn$;

COMMENT ON FUNCTION shardpg.move_replica(text, integer, integer) IS
    'Legacy port-only compatibility overload. Ambiguous ports are rejected; use the host+port overload. Migration and cleanup remain safety-fenced.';

CREATE OR REPLACE FUNCTION partdist.partition_map_unregister(p_ids bigint[])
RETURNS integer LANGUAGE plpgsql AS $fn$
DECLARE
    v_g0 integer;
    v_idx bigint;
    v_ids bigint[];
    v_batch bigint[];
    v_payload jsonb;
    v_key text;
    v_ticket jsonb;
    v_raw text;
    v_unverified text;
    v_first integer;
    i integer;
    r record;
BEGIN
    IF p_ids IS NULL OR cardinality(p_ids) = 0 THEN
        RETURN 0;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true) THEN
        RAISE EXCEPTION USING ERRCODE = '42501',
            MESSAGE = 'partition registration cleanup requires the Citus coordinator superuser';
    END IF;
    IF array_position(p_ids, NULL) IS NOT NULL
       OR EXISTS (SELECT 1 FROM unnest(p_ids) AS x(id) WHERE id NOT BETWEEN 1 AND 4294967295) THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid shard IDs for partition registration cleanup';
    END IF;
    SELECT array_agg(DISTINCT id ORDER BY id) INTO v_ids FROM unnest(p_ids) AS x(id);
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_dist_shard WHERE shardid = ANY(v_ids)) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'cannot unregister a shard still present in Citus',
            HINT = 'Complete the table drop and verify pg_dist_shard before cleaning control registrations.';
    END IF;
    -- P7-N117: RaftLogEntry.payload has 768 bytes, including the terminator.
    -- Stable sorted batches give the same intent key after an interrupted call.
    FOR v_first IN SELECT generate_series(1, cardinality(v_ids), 32) LOOP
        v_batch := v_ids[v_first:v_first + 31];
        v_payload := jsonb_build_object('partition_ids', to_jsonb(v_batch));
        v_key := 'partition-drop:' || md5(v_payload::text);
        v_idx := 0;
        FOR i IN 1..20 LOOP
            SELECT leader_node_id INTO v_g0 FROM partdist.pg_raft_group_status() WHERE group_id = 0;
            EXIT WHEN coalesce(v_g0, 0) > 0;
            PERFORM pg_catalog.pg_sleep(1);
        END LOOP;
        IF coalesce(v_g0, 0) <= 0 THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = 'control group has no leader for partition registration cleanup';
        END IF;
        v_ticket := partdist.control_proposal_reserve_remote(v_key, 'OP_PARTITION_DROP', v_payload);
        IF v_ticket->>'fresh' = 'true' THEN
            BEGIN
                v_raw := partdist.node_exec(v_g0, format(
                    'SELECT partdist.pg_raft_group_propose(0, ''OP_PARTITION_DROP'', %L)',
                    v_payload::text));
            EXCEPTION WHEN OTHERS THEN
                v_raw := NULL;
            END;
            IF coalesce(v_raw ~ '^[1-9][0-9]*$', false) THEN
                v_idx := v_raw::bigint;
                PERFORM partdist.control_proposal_observe_remote(
                    v_key, 'OP_PARTITION_DROP', v_payload, v_idx, false);
            END IF;
        ELSE
            v_raw := v_ticket->>'journal_index';
            IF coalesce(v_raw ~ '^[1-9][0-9]*$', false) THEN
                v_idx := v_raw::bigint;
            END IF;
        END IF;
        IF v_idx <= 0 THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = 'partition-drop control proposal outcome is unknown',
                DETAIL = format('intent key=%s; no committed index is recorded', v_key),
                HINT = 'Preserve the intent and inspect the durable control log. A repeat with the same shard set will not append this batch again.';
        END IF;
        FOR i IN 1..30 LOOP
            v_unverified := NULL;
            FOR r IN SELECT node_id, hostname, port, status FROM partdist.node_map ORDER BY node_id LOOP
                IF r.status IS DISTINCT FROM 'active' THEN
                    v_unverified := concat_ws(',', v_unverified, r.node_id::text);
                    CONTINUE;
                END IF;
                v_raw := partdist.addr_exec(r.hostname, r.port, format(
                    'SELECT (EXISTS (SELECT 1 FROM partdist.pg_raft_group_status() '
                    'WHERE group_id = 0 AND last_applied >= %s) '
                    'AND NOT EXISTS (SELECT 1 FROM partdist.partition_map '
                    'WHERE partition_id::bigint = ANY(%L::bigint[])))::text',
                    v_idx, v_batch), false);
                IF v_raw IS DISTINCT FROM 'true' THEN
                    v_unverified := concat_ws(',', v_unverified, r.node_id::text);
                END IF;
            END LOOP;
            EXIT WHEN v_unverified IS NULL;
            PERFORM pg_catalog.pg_sleep(1);
        END LOOP;
        IF v_unverified IS NOT NULL THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = 'partition-drop control proposal is committed but its SQL projection is pending',
                DETAIL = format('index=%s; batch=%s; unverified nodes=%s', v_idx, v_batch, v_unverified),
                HINT = 'Keep the operation pending. Check each node last_applied and partition_map, then retry the same shard set.';
        END IF;
        PERFORM partdist.control_proposal_observe_remote(
            v_key, 'OP_PARTITION_DROP', v_payload, v_idx, true,
            jsonb_build_object('partition_ids', v_batch, 'control_index', v_idx));
    END LOOP;
    RETURN 0;
END $fn$;
COMMENT ON FUNCTION partdist.partition_map_unregister(bigint[]) IS
    '经组 0 日志删除已从 Citus 移除分片的主从登记；每个批次持久记录意图和索引，等待所有登记节点应用并核对缺席，结果未知时保持待核查。';

-- RDL recovery needs this checked durability boundary on already installed
-- pg_partdist databases as well as on fresh installs. It never changes Citus
-- metadata or business transaction routing.
CREATE OR REPLACE FUNCTION partdist.partwal_verify_and_sync_record(
    p_partition_id OID,
    p_partition_lsn BIGINT,
    p_orig_lsn PG_LSN,
    p_rmid INTEGER,
    p_info INTEGER,
    p_flags INTEGER,
    p_gxid BIGINT,
    p_data BYTEA
) RETURNS BIGINT LANGUAGE c STRICT VOLATILE
    AS '$libdir/pg_partdist', 'pg_partdist_partwal_verify_and_sync_record';

CREATE OR REPLACE FUNCTION partdist.partwal_stage_conflict_truncate(
    p_partition_id OID, p_group_id BIGINT, p_conflict_index BIGINT,
    p_keep_plsn BIGINT, p_old_term BIGINT, p_replacement_term BIGINT
) RETURNS JSONB LANGUAGE c STRICT VOLATILE
    AS '$libdir/pg_partdist', 'pg_partdist_partwal_stage_conflict_truncate';

CREATE OR REPLACE FUNCTION partdist.partwal_conflict_truncate_status(
    p_partition_id OID
) RETURNS JSONB LANGUAGE c STRICT VOLATILE
    AS '$libdir/pg_partdist', 'pg_partdist_partwal_conflict_truncate_status';

CREATE OR REPLACE FUNCTION partdist.partwal_verify_prefix_inventory(
    p_partition_id OID, p_keep_plsn BIGINT
) RETURNS JSONB LANGUAGE c STRICT VOLATILE
    AS '$libdir/pg_partdist', 'pg_partdist_partwal_verify_prefix_inventory';

CREATE OR REPLACE FUNCTION partdist.partwal_resolve_conflict_truncate(
    p_partition_id OID, p_group_id BIGINT, p_conflict_index BIGINT,
    p_old_term BIGINT, p_replacement_term BIGINT, p_resolution TEXT,
    p_expected_final_plsn BIGINT
) RETURNS JSONB LANGUAGE c STRICT VOLATILE
    AS '$libdir/pg_partdist', 'pg_partdist_partwal_resolve_conflict_truncate';

REVOKE ALL ON FUNCTION partdist.partwal_verify_and_sync_record(
    OID, BIGINT, PG_LSN, INTEGER, INTEGER, INTEGER, BIGINT, BYTEA),
    partdist.cleanup_partition_wal(OID, PG_LSN),
    partdist.alloc_partition_lsn(OID),
    partdist.partwal_truncate_to(OID, BIGINT),
    partdist.partwal_stage_conflict_truncate(OID, BIGINT, BIGINT, BIGINT, BIGINT, BIGINT),
    partdist.partwal_conflict_truncate_status(OID),
    partdist.partwal_verify_prefix_inventory(OID, BIGINT),
    partdist.partwal_resolve_conflict_truncate(OID, BIGINT, BIGINT, BIGINT, BIGINT, TEXT, BIGINT)
    FROM PUBLIC;

COMMIT;
