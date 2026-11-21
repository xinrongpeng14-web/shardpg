-- Every invocation verifies the original RLI identity and the locally committed
-- OP_REBASE + FULL/END prefix before physical replay. Ordinary AppendEntries
-- already persisted the complete history; no import or cursor reset is used. The plan comes from that verified RDL, not SQL
-- metadata or a caller-provided source file locator. No business GUC is changed.
CREATE OR REPLACE FUNCTION partdist.restore_original_replica(
    p_group bigint,p_request uuid,p_timeout_ms integer DEFAULT 60000)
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
    source_node integer;
    expected jsonb;
    observed jsonb;
    roles integer[];
    ords integer[];
    spcs oid[];
    dbs oid[];
    rels oid[];
    applied bigint;
BEGIN
    IF p_timeout_ms<1 OR p_timeout_ms>300000 THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='original replica replay timeout must be between 1 and 300000 ms';
    END IF;
    imported := partdist.pg_raft_group_original_replay_plan(p_group,p_request);
    loc := (imported->>'local_oid')::oid;
    source_node := (partdist.pg_raft_membership_status(p_group)->>'leader_node')::integer;
    IF coalesce(source_node,0)<=0 THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='original replica recovery is waiting for an elected data leader',
            HINT='Retry the same recovery request after this group has a leader.';
    END IF;
    PERFORM partdist.verify_local_replica_schema(loc,p_group,source_node);
    plan := imported->'baseline_plan';
    IF plan IS NULL OR plan='null'::jsonb THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='no complete committed targeted original replica baseline is available',
            HINT='Run pg_raft_group_prepare_original_baseline alone on the current data leader and retry that same recovery UUID until baseline_committed, then resume here.';
    END IF;
    IF (plan->>'end_plsn')::bigint>(imported->>'physical_plsn')::bigint THEN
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
        IF baseline->>'state'<>'missing' OR baseline->>'checkpoint_durable' IS NOT NULL THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='original replica has incomplete replay history without its mapping',
                HINT='Preserve the relation, checkpoint, baseline and RDL. Restore the exact verified mapping through controlled recovery; never initialize over this state.';
        END IF;
        PERFORM partdist.replay_set_locmap(loc::regclass,roles,ords,spcs,dbs,rels,(plan->>'base_plsn')::bigint);
        mapping := partdist.replay_mapping_status(loc);
    END IF;
    IF mapping->>'state'<>'present' OR mapping->>'base_plsn' IS DISTINCT FROM plan->>'base_plsn' THEN
        RAISE EXCEPTION USING ERRCODE='XX001', MESSAGE='persisted original replica replay origin conflicts with its committed baseline';
    END IF;
    IF baseline->>'state'<>'complete' THEN
    SELECT jsonb_agg(jsonb_build_array(x.role,x.ord,x.spc,x.db,x.relnum,l.spc::bigint,l.db::bigint,l.relnum::bigint)
                     ORDER BY x.role,x.ord)
      INTO expected FROM jsonb_to_recordset(plan->'fileset') AS x(role integer,ord integer,spc bigint,db bigint,relnum bigint)
      FULL JOIN partdist.shard_fileset(loc::regclass) l ON x.role=l.role AND x.ord=l.ord;
    SELECT jsonb_agg(jsonb_build_array(x.role,x.ord,x.spc,x.db,x.relnum,x.local_spc,x.local_db,x.local_relnum)
                     ORDER BY x.role,x.ord)
      INTO observed FROM jsonb_to_recordset(mapping->'fileset') AS x(role integer,ord integer,spc bigint,db bigint,relnum bigint,
                                                                 local_spc bigint,local_db bigint,local_relnum bigint);
    IF expected IS DISTINCT FROM observed THEN
        RAISE EXCEPTION USING ERRCODE='XX001', MESSAGE='original replica file mapping differs from the source baseline or local relation fileset',
            HINT='Inspect schema, indexes, TOAST and relation identities; do not overwrite the existing mapping.';
    END IF;
    END IF;
    PERFORM partdist.replay_enable(loc::regclass);
    -- Replay through the verified committed prefix captured above. Local flush
    -- alone never authorizes replay.
    applied := partdist.replay_catchup(loc::regclass,(imported->>'physical_plsn')::bigint,p_timeout_ms);
    baseline := partdist.shard_baseline_status(loc);
    IF baseline->>'state'<>'complete' OR baseline->>'baseline_durable'<>'true' OR
       baseline->>'base_plsn' IS DISTINCT FROM plan->>'base_plsn' OR
       baseline->>'end_plsn' IS DISTINCT FROM plan->>'end_plsn' OR
       (baseline->>'checkpoint_durable')::bigint<(plan->>'end_plsn')::bigint THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='original replica replay has not established a matching durable baseline',
            HINT='Inspect replay_status, shard_baseline_status and server logs, then resume the same recovery UUID. Do not switch routing or clean the source.';
    END IF;
    imported := partdist.pg_raft_group_original_replay_status(p_group,p_request);
    IF imported->>'recovery_verified' IS DISTINCT FROM 'true' THEN
        RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original replica has not durably replayed the committed recovery prefix';
    END IF;
    RETURN jsonb_build_object('state','original_replica_baseline_restored','group_id',p_group,
        'local_oid',loc::bigint,'baseline_plan',plan,'baseline',baseline,'applied_plsn',applied,
        'restart_verified',false,'membership_changed',false,'source_cleanup_allowed',false);
END
$fn$;
REVOKE ALL ON FUNCTION partdist.restore_original_replica(bigint,uuid,integer) FROM PUBLIC;
