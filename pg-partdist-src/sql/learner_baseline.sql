CREATE OR REPLACE FUNCTION partdist.replay_mapping_status(oid)
RETURNS jsonb AS '$libdir/pg_partdist','pg_partdist_replay_mapping_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.replay_mapping_status(oid) FROM PUBLIC;

-- Every invocation revalidates and independently imports the committed prefix
-- before any physical replay. The plan comes from that verified RDL, not SQL
-- metadata or a caller-provided source file locator. No business GUC is changed.
CREATE OR REPLACE FUNCTION partdist.restore_learner_baseline(
    p_group bigint,p_source integer,p_invitation uuid,p_timeout_ms integer DEFAULT 60000)
RETURNS jsonb LANGUAGE plpgsql VOLATILE STRICT
SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false
AS $fn$
DECLARE
    imported jsonb;
    plan jsonb;
    mapping jsonb;
    baseline jsonb;
    loc oid;
    expected jsonb;
    observed jsonb;
    roles integer[];
    ords integer[];
    spcs oid[];
    dbs oid[];
    rels oid[];
    applied bigint;
    mapping_created boolean := false;
BEGIN
    IF p_timeout_ms<1 OR p_timeout_ms>300000 THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='learner replay timeout must be between 1 and 300000 ms';
    END IF;
    imported := partdist.pg_raft_group_import_learner(p_group,p_source,p_invitation);
    loc := (imported->>'local_oid')::oid;
    PERFORM partdist.verify_local_replica_schema(loc,p_group,p_source);
    plan := imported->'baseline_plan';
    IF plan IS NULL OR plan='null'::jsonb THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='no complete committed targeted learner baseline is available',
            HINT='Run pg_raft_group_prepare_learner_baseline alone on the source data leader and retry that same invitation until baseline_committed, then resume here.';
    END IF;
    IF (plan->>'end_plsn')::bigint>(imported->>'physical_plsn')::bigint OR
       (plan->>'end_index')::bigint>(imported->>'journal_commit_index')::bigint THEN
        RAISE EXCEPTION USING ERRCODE='XX001', MESSAGE='baseline exceeds the independently durable imported prefix';
    END IF;
    baseline := partdist.shard_baseline_status(loc);
    mapping := partdist.replay_mapping_status(loc);
        SELECT array_agg(x.role ORDER BY x.role,x.ord),array_agg(x.ord ORDER BY x.role,x.ord),
               array_agg(x.spc::oid ORDER BY x.role,x.ord),array_agg(x.db::oid ORDER BY x.role,x.ord),
               array_agg(x.relnum::oid ORDER BY x.role,x.ord)
          INTO roles,ords,spcs,dbs,rels FROM jsonb_to_recordset(plan->'fileset')
          AS x(role integer,ord integer,spc bigint,db bigint,relnum bigint);
    IF mapping->>'state'='missing' THEN
        IF baseline->>'state'<>'missing' OR baseline->>'checkpoint_durable' IS NOT NULL OR pg_relation_size(loc)<>0 THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='learner lost its replay mapping or has unexplained physical data',
                HINT='Preserve the relation, checkpoint, baseline and RDL. Restore the exact verified mapping through controlled recovery; never initialize over this state.';
        END IF;
        PERFORM partdist.replay_set_locmap(loc::regclass,roles,ords,spcs,dbs,rels,(plan->>'base_plsn')::bigint);
        mapping_created := true;
        mapping := partdist.replay_mapping_status(loc);
    END IF;
    IF mapping->>'state'<>'present' OR mapping->>'base_plsn' IS DISTINCT FROM plan->>'base_plsn' THEN
        RAISE EXCEPTION USING ERRCODE='XX001', MESSAGE='persisted learner replay origin conflicts with its committed baseline';
    END IF;
    SELECT jsonb_agg(jsonb_build_array(x.role,x.ord,x.spc,x.db,x.relnum,l.spc::bigint,l.db::bigint,l.relnum::bigint)
                     ORDER BY x.role,x.ord)
      INTO expected FROM jsonb_to_recordset(plan->'fileset') AS x(role integer,ord integer,spc bigint,db bigint,relnum bigint)
      FULL JOIN partdist.shard_fileset(loc::regclass) l ON x.role=l.role AND x.ord=l.ord;
    SELECT jsonb_agg(jsonb_build_array(x.role,x.ord,x.spc,x.db,x.relnum,x.local_spc,x.local_db,x.local_relnum)
                     ORDER BY x.role,x.ord)
      INTO observed FROM jsonb_to_recordset(mapping->'fileset') AS x(role integer,ord integer,spc bigint,db bigint,relnum bigint,
                                                                 local_spc bigint,local_db bigint,local_relnum bigint);
    IF expected IS DISTINCT FROM observed THEN
        RAISE EXCEPTION USING ERRCODE='XX001', MESSAGE='learner file mapping differs from the source baseline or local relation fileset',
            HINT='Inspect schema, indexes, TOAST and relation identities; do not overwrite the existing mapping.';
    END IF;
    IF NOT mapping_created THEN
        -- The first call may have persisted locmap but failed before its
        -- mandatory PG checkpoint. Repeat only the verified identical map
        -- and complete that checkpoint before arming physical replay.
        PERFORM partdist.replay_set_locmap(loc::regclass,roles,ords,spcs,dbs,rels,(plan->>'base_plsn')::bigint);
    END IF;
    PERFORM partdist.replay_enable(loc::regclass);
    -- Stop at this baseline END. Later catchup/admission has its own fresh
    -- committed upper bound; local flush alone never authorizes replay.
    applied := partdist.replay_catchup(loc::regclass,(plan->>'end_plsn')::bigint,p_timeout_ms);
    baseline := partdist.shard_baseline_status(loc);
    IF baseline->>'state'<>'complete' OR baseline->>'baseline_durable'<>'true' OR
       baseline->>'base_plsn' IS DISTINCT FROM plan->>'base_plsn' OR
       baseline->>'end_plsn' IS DISTINCT FROM plan->>'end_plsn' OR
       (baseline->>'checkpoint_durable')::bigint<(plan->>'end_plsn')::bigint THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='learner replay has not established a matching durable baseline',
            HINT='Inspect replay_status, shard_baseline_status and server logs, then resume the same invitation. Do not switch routing or clean the source.';
    END IF;
    RETURN jsonb_build_object('state','baseline_restored_nonvoting','group_id',p_group,
        'local_oid',loc::bigint,'baseline_plan',plan,'baseline',baseline,'applied_plsn',applied,
        'restart_verified',false,'voting',false,'source_cleanup_allowed',false);
END
$fn$;
REVOKE ALL ON FUNCTION partdist.restore_learner_baseline(bigint,integer,uuid,integer) FROM PUBLIC;
