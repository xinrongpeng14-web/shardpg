-- Projection of committed control-group allocation entries. This SQL table
-- does not itself grant a vote: group creation must revalidate the exact
-- index/term against the independent, committed control journal.
CREATE TABLE IF NOT EXISTS partdist.raft_group_genesis (
    group_id bigint PRIMARY KEY CHECK (group_id > 0),
    cluster_uuid uuid NOT NULL,
    generation numeric(20,0) NOT NULL CHECK (generation > 0),
    placement_node integer NOT NULL CHECK (placement_node BETWEEN 1 AND 65534),
    change_id uuid NOT NULL UNIQUE,
    control_index bigint NOT NULL UNIQUE CHECK (control_index > 0),
    control_term bigint NOT NULL CHECK (control_term > 0),
    state text NOT NULL DEFAULT 'allocated' CHECK (state IN ('allocated','deleted')),
    created_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    tombstone_index bigint,
    tombstone_term bigint,
    CHECK (generation = group_id::numeric + 1),
    CHECK ((state='allocated' AND deleted_at IS NULL AND tombstone_index IS NULL AND tombstone_term IS NULL)
        OR (state='deleted' AND deleted_at IS NOT NULL AND tombstone_index > control_index AND tombstone_term > 0))
);

COMMENT ON TABLE partdist.raft_group_genesis IS
    'Committed control-group allocation projection; verify independent Raft journal before voter/learner bootstrap.';

CREATE OR REPLACE FUNCTION partdist.raft_apply_group_allocate(
    p_payload jsonb, p_index bigint, p_term bigint)
RETURNS boolean LANGUAGE plpgsql AS $fn$
DECLARE
    v_keys integer;
    v_allowed boolean;
    v_gid bigint;
    v_uuid uuid;
    v_generation numeric(20,0);
    v_placement integer;
    v_change uuid;
    v_seen integer;
BEGIN
    IF p_index <= 0 OR p_term <= 0 OR jsonb_typeof(p_payload) IS DISTINCT FROM 'object' THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='invalid committed group allocation envelope';
    END IF;
    SELECT count(*), bool_and(k=ANY(ARRAY['group_id','cluster_uuid','generation','placement_node','change_id']))
      INTO v_keys,v_allowed FROM jsonb_object_keys(p_payload) AS keys(k);
    IF v_keys<>5 OR v_allowed IS DISTINCT FROM true OR
       (p_payload->>'group_id') !~ '^[1-9][0-9]*$' OR
       (p_payload->>'generation') !~ '^[1-9][0-9]*$' OR
       (p_payload->>'placement_node') !~ '^[1-9][0-9]*$' OR
       (p_payload->>'cluster_uuid') IS NULL OR
       (p_payload->>'change_id') IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='group allocation has missing or extra fields';
    END IF;
    v_gid := (p_payload->>'group_id')::bigint;
    v_generation := (p_payload->>'generation')::numeric(20,0);
    v_uuid := (p_payload->>'cluster_uuid')::uuid;
    v_placement := (p_payload->>'placement_node')::integer;
    v_change := (p_payload->>'change_id')::uuid;
    -- A historical allocation must replay even if its placement is now down
    -- or removed. Liveness/eligibility belongs to the proposer and later
    -- membership state, not to this deterministic state-machine projection.
    IF v_gid <= 0 OR v_generation <> v_gid::numeric+1 OR
       v_uuid::text <> partdist.pg_raft_cluster_uuid() OR
       v_change = '00000000-0000-0000-0000-000000000000'::uuid OR
       v_placement NOT BETWEEN 1 AND 65534 THEN
        RAISE EXCEPTION USING ERRCODE='22023',
            MESSAGE='group allocation identity, placement, or generation is invalid';
    END IF;
    -- Reconciliation scans the committed journal repeatedly. An exact
    -- projection needs no UPDATE, WAL traffic, or row lock each round.
    IF EXISTS (
        SELECT 1 FROM partdist.raft_group_genesis g
        WHERE g.group_id=v_gid AND g.cluster_uuid=v_uuid
          AND g.generation=v_generation AND g.placement_node=v_placement
          AND g.change_id=v_change AND g.control_index=p_index
          AND g.control_term=p_term AND g.state='allocated'
    ) THEN
        RETURN true;
    END IF;
    INSERT INTO partdist.raft_group_genesis
        (group_id,cluster_uuid,generation,placement_node,change_id,control_index,control_term)
    VALUES (v_gid,v_uuid,v_generation,v_placement,v_change,p_index,p_term)
    ON CONFLICT (group_id) DO UPDATE SET group_id=EXCLUDED.group_id
    WHERE raft_group_genesis.cluster_uuid=EXCLUDED.cluster_uuid
      AND raft_group_genesis.generation=EXCLUDED.generation
      AND raft_group_genesis.placement_node=EXCLUDED.placement_node
      AND raft_group_genesis.change_id=EXCLUDED.change_id
      AND raft_group_genesis.control_index=EXCLUDED.control_index
      AND raft_group_genesis.control_term=EXCLUDED.control_term
      AND raft_group_genesis.state='allocated';
    GET DIAGNOSTICS v_seen=ROW_COUNT;
    IF v_seen<>1 THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='conflicting committed group allocation; refusing to replace genesis';
    END IF;
    RETURN true;
END $fn$;

REVOKE ALL ON FUNCTION partdist.raft_apply_group_allocate(jsonb,bigint,bigint) FROM PUBLIC;
