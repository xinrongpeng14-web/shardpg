-- Run in each existing database after deploying the matching pg_raft binary.
-- Absence, NULL or an error when calling this function means unsupported.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_membership_change_supported(p_group_id bigint)
    RETURNS boolean LANGUAGE c STRICT STABLE PARALLEL SAFE
    AS '$libdir/pg_raft', 'pg_raft_group_membership_change_supported';

COMMENT ON FUNCTION partdist.pg_raft_group_membership_change_supported(bigint) IS
    'Control-group staged membership capability. Data groups use the UUID-bound learner, admission, promotion and finalization APIs. The legacy single-step voter change stays disabled.';

-- Prevent re-registration from overwriting an existing voter set.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_create(
    p_group_id bigint, p_members integer[] DEFAULT NULL
) RETURNS boolean LANGUAGE plpgsql VOLATILE
    SET search_path = partdist, pg_catalog
AS $fn$
DECLARE
    v_members integer[] := p_members;
    v_existing integer[];
BEGIN
    IF p_group_id IS NULL OR p_group_id <= 0 THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='pg_raft: group_id must be positive';
    END IF;
    IF v_members IS NULL OR cardinality(v_members)=0 THEN
        SELECT ARRAY[m.primary_node] || coalesce(m.secondary_nodes, ARRAY[]::integer[])
          INTO v_members FROM partdist.partition_map m
         WHERE m.partition_id::bigint=p_group_id AND m.primary_node > 0;
    END IF;
    IF v_members IS NULL OR cardinality(v_members)=0 OR cardinality(v_members)>32 OR
       array_position(v_members, NULL) IS NOT NULL OR
       EXISTS (SELECT 1 FROM unnest(v_members) AS x WHERE x <= 0 OR x >= 65535) OR
       cardinality(v_members) <> (SELECT count(DISTINCT x) FROM unnest(v_members) AS x) THEN
        RAISE EXCEPTION USING ERRCODE='22023',
            MESSAGE='pg_raft: group members must be 1..32 unique valid node IDs',
            HINT='For implicit membership, partition_map must already contain a valid, complete voter set.';
    END IF;
    INSERT INTO partdist.raft_group (group_id, members)
    VALUES (p_group_id, v_members) ON CONFLICT (group_id) DO NOTHING;
    SELECT members INTO v_existing FROM partdist.raft_group WHERE group_id=p_group_id FOR UPDATE;
    IF v_existing IS NULL OR cardinality(v_existing)=0 OR
       cardinality(v_existing)<>cardinality(v_members) OR
       NOT (v_existing @> v_members AND v_members @> v_existing) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',
            MESSAGE=format('pg_raft: cannot replace or infer members of existing group %s',p_group_id),
            HINT='Re-register the same voter set or use the staged membership protocol to change it.';
    END IF;
    IF NOT partdist.pg_raft_group_create_internal(p_group_id, v_members) THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='pg_raft: could not create or restore group';
    END IF;
    RETURN true;
END;
$fn$;

-- Install on every existing database as well as new extensions. The loaded
-- C internal entrypoint is independently fenced before any side effects.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_reset()
    RETURNS integer LANGUAGE plpgsql VOLATILE
    SET search_path = partdist, pg_catalog
AS $fn$
BEGIN
    RAISE EXCEPTION USING ERRCODE='0A000',
        MESSAGE='pg_raft: bulk group reset is disabled',
        HINT='Preserve existing groups and files; safe group lifecycle and recovery are not yet implemented.';
END;
$fn$;

COMMENT ON FUNCTION partdist.pg_raft_group_reset() IS
    'Temporarily disabled: bulk reset cannot safely coordinate transactional registry and nontransactional group files.';
