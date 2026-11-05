-- Fixed, local extension schema. No setting disables VACU business transactions.
CREATE TABLE IF NOT EXISTS partdist.learner_storage_prepare (
    group_id bigint PRIMARY KEY CHECK (group_id > 0),
    invitation uuid NOT NULL UNIQUE,
    source_node integer NOT NULL CHECK (source_node BETWEEN 1 AND 65534),
    target_node integer NOT NULL CHECK (target_node BETWEEN 1 AND 65534),
    generation numeric NOT NULL,
    incarnation numeric NOT NULL,
    local_oid oid NOT NULL UNIQUE,
    relfilenode oid NOT NULL,
    logical_oid oid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (source_node <> target_node AND local_oid <> 0 AND relfilenode <> 0),
    CHECK (invitation <> '00000000-0000-0000-0000-000000000000'::uuid)
);
REVOKE ALL ON partdist.learner_storage_prepare FROM PUBLIC;

-- This creates only the one absent shard's empty schema and records its OID
-- in the same PG transaction. The independent baseline/import step must run
-- in a LATER standalone statement and verify committed catalog/WAL plus the
-- durable RLI/prefix receipt. These SQL rows confer no vote or cleanup right.
CREATE OR REPLACE FUNCTION partdist.prepare_learner_storage(
    p_group_id bigint, p_source integer, p_invitation uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE STRICT
SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false
SET citus.enable_ddl_propagation=off
AS $fn$
DECLARE
    v_stage jsonb;
    v_identity jsonb;
    v_active boolean := false;
    v_admission jsonb;
    v_old partdist.learner_storage_prepare%ROWTYPE;
    v_logical oid;
    v_name text;
    v_name_parts text[];
    v_schema name;
    v_local oid;
    v_filenode oid;
    v_target integer := current_setting('pg_raft.node_id')::integer;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname=current_user AND rolsuper) THEN
        RAISE EXCEPTION USING ERRCODE='42501', MESSAGE='learner storage preparation requires superuser';
    END IF;
    -- A lost reply may be retried after admission already became durable.
    -- Revalidate the original C receipt, never restage or recreate ACTIVE data.
    -- The receipt binds the invitation/source, node incarnation and exact OID.
    v_identity := partdist.pg_raft_local_incarnation_status(p_group_id);
    v_active := coalesce(v_identity->>'state'='active',false);
    IF v_identity->>'state' IN ('staging','active') THEN
        v_admission := partdist.pg_raft_group_learner_admission_status(p_group_id,p_source,p_invitation);
    END IF;
    -- A receipt may already be durable while RLI remains STAGING after a
    -- failed activation publication. Resume that frozen admission; importing
    -- again would conflict with its existing history/seen/hardstate.
    IF v_active OR v_admission->>'state'='admission_recorded' THEN
        v_stage := partdist.pg_raft_group_admit_learner(p_group_id,p_source,p_invitation);
        IF v_stage->>'state' IS DISTINCT FROM 'learner_admitted' THEN
            RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='existing learner admission could not be verified';
        END IF;
        v_identity := partdist.pg_raft_local_incarnation_status(p_group_id);
        v_active := v_identity->>'state'='active';
        IF v_active IS DISTINCT FROM true THEN
            RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='learner activation publication is not confirmed';
        END IF;
    ELSE
        -- Standalone/no prior writes; authenticated source evidence and the
        -- complete control allocation still precede a new schema preparation.
        v_stage := partdist.pg_raft_group_stage_learner(p_group_id,p_source,p_invitation);
        IF v_stage->>'state' IS DISTINCT FROM 'prefix_staged_nonvoting' THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='learner prefix is not durably staged';
        END IF;
        v_identity := partdist.pg_raft_local_incarnation_status(p_group_id);
        IF v_identity->>'state' IS DISTINCT FROM 'staging' OR
           (v_identity->>'authorization_group_id')::bigint IS DISTINCT FROM p_group_id OR
           (v_identity->>'request_id')::uuid IS DISTINCT FROM p_invitation THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='learner storage invitation and local incarnation disagree';
        END IF;
    END IF;
    PERFORM pg_catalog.pg_advisory_xact_lock(1381190739, (p_group_id % 2147483647)::integer);
    SELECT logicalrelid INTO v_logical FROM pg_catalog.pg_dist_shard WHERE shardid=p_group_id;
    IF v_logical IS NULL OR NOT EXISTS (SELECT 1 FROM pg_catalog.pg_class WHERE oid=v_logical AND relkind='r' AND relpersistence='p') THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='learner logical table metadata is missing or incompatible',
            HINT='Synchronize Citus metadata through the coordinator and verify the shard schema; do not create metadata rows manually.';
    END IF;
    -- shard_name() can return an unqualified identifier when its namespace
    -- was visible inside Citus. Never let our security search_path select the
    -- physical relation's schema (in particular pg_catalog).
    SELECT n.nspname INTO STRICT v_schema FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE c.oid=v_logical;
    v_name_parts := pg_catalog.parse_ident(pg_catalog.shard_name(v_logical,p_group_id),true);
    v_name := format('%I.%I',v_schema,v_name_parts[array_length(v_name_parts,1)]);
    SELECT * INTO v_old FROM partdist.learner_storage_prepare WHERE group_id=p_group_id;
    IF FOUND THEN
        v_local := pg_catalog.to_regclass(v_name)::oid;
        SELECT relfilenode INTO v_filenode FROM pg_catalog.pg_class WHERE oid=v_local;
        IF v_old.invitation<>p_invitation OR v_old.source_node<>p_source OR v_old.target_node<>v_target OR
           v_old.generation<>(v_identity->>'group_generation')::numeric OR
           v_old.incarnation<>(v_identity->>'local_incarnation')::numeric OR
           v_old.logical_oid<>v_logical OR v_local IS DISTINCT FROM v_old.local_oid OR
           v_filenode IS DISTINCT FROM v_old.relfilenode OR
           NOT EXISTS (SELECT 1 FROM partdist.shard_identity WHERE global_shard_id=p_group_id
                        AND local_oid=v_old.local_oid AND relfilenode=v_old.relfilenode
                        AND logical_relid=v_logical) THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='existing learner storage does not match the original preparation',
                HINT='Preserve existing tables and operation records; use the same invitation and inspect identity/OID/relfilenode changes.';
        END IF;
        RETURN jsonb_build_object('state',CASE WHEN v_active THEN 'previously_admitted_storage' ELSE 'empty_schema_prepared' END,'group_id',p_group_id,
            'local_oid',v_local::bigint,'relfilenode',v_filenode::bigint,'already_prepared',true,
            'baseline_verified',false,'admission_receipt_verified',v_active,'voting_granted',false);
    END IF;
    IF v_active THEN
        RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='active learner has lost its committed storage preparation receipt',
            HINT='Preserve the existing relation and durable identity; restore the matching catalog history instead of recreating storage.';
    END IF;
    IF pg_catalog.to_regclass(v_name) IS NOT NULL OR
       EXISTS (SELECT 1 FROM partdist.shard_identity WHERE global_shard_id=p_group_id) THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='target already has this shard without matching preparation provenance',
            HINT='This operation preserves existing data. Recover or retire that exact replica through the verified rejoin protocol; other shards on this worker are permitted.';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_prepared_xacts) THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='prepared transactions prevent new learner storage preparation',
            HINT='Resolve pending transactions using their VACU decisions, then retry the same invitation.';
    END IF;
    EXECUTE format('CREATE TABLE %s (LIKE %s INCLUDING ALL)',v_name,v_logical::regclass);
    EXECUTE format('ALTER TABLE %s SET (autovacuum_enabled=off,toast.autovacuum_enabled=off)',v_name);
    EXECUTE format('ALTER TABLE %s ADD CONSTRAINT shardpg_learner_write_fence CHECK(false) NOT VALID',v_name);
    v_local := pg_catalog.to_regclass(v_name)::oid;
    IF partdist.register_shard_identity(v_local) IS DISTINCT FROM p_group_id THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='new target relation does not match the global shard identity';
    END IF;
    SELECT relfilenode INTO STRICT v_filenode FROM pg_catalog.pg_class WHERE oid=v_local;
    IF pg_catalog.pg_relation_size(v_local)<>0 THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='new learner heap is unexpectedly nonempty';
    END IF;
    INSERT INTO partdist.learner_storage_prepare
        (group_id,invitation,source_node,target_node,generation,incarnation,local_oid,relfilenode,logical_oid)
    VALUES(p_group_id,p_invitation,p_source,v_target,(v_identity->>'group_generation')::numeric,
        (v_identity->>'local_incarnation')::numeric,v_local,v_filenode,v_logical);
    RETURN jsonb_build_object('state','empty_schema_prepared','group_id',p_group_id,
        'local_oid',v_local::bigint,'relfilenode',v_filenode::bigint,'already_prepared',false,
        'baseline_verified',false,'voting',false);
END
$fn$;
REVOKE ALL ON FUNCTION partdist.prepare_learner_storage(bigint,integer,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.prepare_learner_storage(bigint,integer,uuid) IS
'Prepare exactly one absent learner shard schema under authenticated durable invitation; atomic catalog/OID receipt and idempotent retry, preserves all other shards. Requires standalone autocommit on target worker. No physical baseline, Raft activation, voting, routing or source-cleanup authorization.';
