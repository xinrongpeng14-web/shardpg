-- Source/upgrade script for SHARD KEY preparation and initial-voter admission
-- stages. Install on each node/database with the matching pg_partdist and
-- pg_raft binaries. This script deliberately leaves protocol version 0: the
-- learner promotion, route and cleanup protocols must also be complete.

CREATE TABLE IF NOT EXISTS partdist.shardpg_onboarding_operation (
    operation_id uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
    table_oid oid NOT NULL UNIQUE,
    table_schema name NOT NULL,
    table_name name NOT NULL,
    table_relfilenode oid NOT NULL,
    cluster_uuid uuid NOT NULL,
    requested_replicas integer NOT NULL CHECK (requested_replicas BETWEEN 1 AND 16),
    state text NOT NULL DEFAULT 'schema_ready'
        CHECK (state IN ('schema_ready','partial','awaiting_membership')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (operation_id <> '00000000-0000-0000-0000-000000000000'::uuid),
    CHECK (table_relfilenode <> 0)
);

CREATE TABLE IF NOT EXISTS partdist.shardpg_onboarding_shard (
    shard_id bigint PRIMARY KEY CHECK (shard_id > 0),
    operation_id uuid NOT NULL REFERENCES partdist.shardpg_onboarding_operation(operation_id),
    allocation_request uuid NOT NULL UNIQUE DEFAULT pg_catalog.gen_random_uuid(),
    placement_node integer NOT NULL CHECK (placement_node BETWEEN 1 AND 65534),
    placement_host text NOT NULL,
    placement_port integer NOT NULL CHECK (placement_port BETWEEN 1 AND 65535),
    stage text NOT NULL DEFAULT 'schema_ready'
        CHECK (stage IN ('schema_ready','allocation_unknown','allocation_projected',
                        'identity_unknown','bootstrap_unknown','placement_prepared',
                        'admission_unknown','placement_admitted')),
    outcome text NOT NULL DEFAULT 'pending'
        CHECK (outcome IN ('pending','confirmed','unknown')),
    control_index bigint CHECK (control_index > 0),
    detail text,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (allocation_request <> '00000000-0000-0000-0000-000000000000'::uuid),
    CHECK (placement_host <> '')
);
-- Upgrade the extension-owned state constraint without rewriting existing
-- operation rows. Legacy placement_prepared rows resume at explicit admission.
ALTER TABLE partdist.shardpg_onboarding_shard
    DROP CONSTRAINT IF EXISTS shardpg_onboarding_shard_stage_check;
ALTER TABLE partdist.shardpg_onboarding_shard
    ADD CONSTRAINT shardpg_onboarding_shard_stage_check
    CHECK (stage IN ('schema_ready','allocation_unknown','allocation_projected',
                    'identity_unknown','bootstrap_unknown','placement_prepared',
                    'admission_unknown','placement_admitted'));
CREATE INDEX IF NOT EXISTS shardpg_onboarding_shard_operation_idx
    ON partdist.shardpg_onboarding_shard(operation_id,shard_id);
REVOKE ALL ON partdist.shardpg_onboarding_operation,
              partdist.shardpg_onboarding_shard FROM PUBLIC;

-- Citus rejects triggers on distributed tables. A NOT VALID CHECK(false) is
-- still enforced for every new tuple and Citus copies it to the physical
-- shard during empty placement creation. It remains until a separately
-- verified membership/route operation can safely admit business writes.
-- This CHECK alone does not stop TRUNCATE or DDL. The coordinator utility
-- guard blocks explicit changes to a pending table, but worker-side direct
-- shard access and less common DDL still need a durable admission guard.
-- Protocol version 0 therefore stays closed.

CREATE OR REPLACE FUNCTION partdist.shardpg_install_onboarding_fence(p_tbl oid)
RETURNS void LANGUAGE plpgsql VOLATILE AS $fn$
DECLARE
    v_name text;
BEGIN
    SELECT format('%I.%I',n.nspname,c.relname) INTO v_name
      FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
     WHERE c.oid=p_tbl AND c.relkind='r' AND c.relpersistence='p';
    IF v_name IS NULL OR EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                                WHERE conrelid=p_tbl AND
                                      conname='shardpg_onboarding_write_fence') THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='onboarding write fence requires a new permanent ordinary table';
    END IF;
    EXECUTE format('ALTER TABLE %s ADD CONSTRAINT shardpg_onboarding_write_fence CHECK (false) NOT VALID',v_name);
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_install_onboarding_fence(oid) FROM PUBLIC;

-- Call in the SAME transaction that creates the empty distributed table,
-- immediately before its first commit. Thus a crash after that commit has a
-- stable per-table operation UUID and per-shard allocation UUID to retry.
CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_begin(p_tbl regclass,
                                                             p_replicas integer)
RETURNS uuid LANGUAGE plpgsql VOLATILE AS $fn$
DECLARE
    v_table pg_catalog.pg_class%ROWTYPE;
    v_schema name;
    v_operation uuid;
    v_cluster uuid;
    v_shards integer := 0;
    v_placement record;
    v_node integer;
    r record;
BEGIN
    IF NOT pg_catalog.citus_is_coordinator() OR p_replicas NOT BETWEEN 1 AND 16 THEN
        RAISE EXCEPTION USING ERRCODE='22023',
            MESSAGE='onboarding begin requires coordinator and 1..16 followers';
    END IF;
    SELECT c.* INTO v_table FROM pg_catalog.pg_class c
     WHERE c.oid=p_tbl AND c.relkind='r' AND c.relpersistence='p';
    SELECT n.nspname INTO v_schema FROM pg_catalog.pg_namespace n
     WHERE n.oid=v_table.relnamespace;
    IF NOT FOUND OR v_table.relfilenode=0 OR
       NOT EXISTS (SELECT 1 FROM pg_catalog.pg_dist_partition d
                   WHERE d.logicalrelid=p_tbl AND d.partmethod='h') OR
       (SELECT count(*) FROM pg_catalog.pg_constraint
         WHERE conrelid=p_tbl AND contype='c' AND NOT convalidated
           AND conname='shardpg_onboarding_write_fence'
           AND pg_catalog.pg_get_expr(conbin,conrelid)='false')<>1 THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='distributed table or active onboarding write fence is missing';
    END IF;
    IF EXISTS (SELECT 1 FROM partdist.shardpg_onboarding_operation
               WHERE table_oid=p_tbl) THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='table already has an onboarding operation; resume its exact operation ID';
    END IF;
    v_cluster:=partdist.pg_raft_cluster_uuid()::uuid;
    v_operation:=pg_catalog.gen_random_uuid();
    INSERT INTO partdist.shardpg_onboarding_operation
        (operation_id,table_oid,table_schema,table_name,table_relfilenode,
         cluster_uuid,requested_replicas)
    VALUES(v_operation,p_tbl,v_schema,v_table.relname,v_table.relfilenode,
           v_cluster,p_replicas);
    FOR r IN SELECT s.shardid FROM pg_catalog.pg_dist_shard s
              WHERE s.logicalrelid=p_tbl ORDER BY s.shardid LOOP
        IF (SELECT count(*) FROM pg_catalog.pg_dist_placement p
             WHERE p.shardid=r.shardid AND p.shardstate=1)<>1 THEN
            RAISE EXCEPTION USING ERRCODE='55000',
                MESSAGE=format('shard %s must have exactly one active Citus placement',r.shardid);
        END IF;
        BEGIN
            SELECT n.nodename,n.nodeport INTO STRICT v_placement
              FROM pg_catalog.pg_dist_placement p
              JOIN pg_catalog.pg_dist_node n ON n.groupid=p.groupid
             WHERE p.shardid=r.shardid AND p.shardstate=1
               AND n.noderole='primary' AND n.isactive;
            SELECT m.node_id INTO STRICT v_node FROM partdist.node_map m
             WHERE m.port=v_placement.nodeport AND m.status='active'
               AND (m.hostname=v_placement.nodename OR
                    (m.hostname IN ('localhost','127.0.0.1') AND
                     v_placement.nodename IN ('localhost','127.0.0.1')));
        EXCEPTION WHEN no_data_found OR too_many_rows THEN
            RAISE EXCEPTION USING ERRCODE='55000',
                MESSAGE=format('shard %s has no unique active Citus placement/node mapping',r.shardid);
        END;
        INSERT INTO partdist.shardpg_onboarding_shard
            (shard_id,operation_id,placement_node,placement_host,placement_port)
        VALUES(r.shardid,v_operation,v_node,
               v_placement.nodename,v_placement.nodeport);
        v_shards:=v_shards+1;
    END LOOP;
    IF v_shards=0 THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='distributed table has no shards';
    END IF;
    RETURN v_operation;
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_begin(regclass,integer) FROM PUBLIC;

-- Called on the allocation-designated worker, as one standalone management
-- statement. It changes only this shard's identity mapping and never clears
-- other shards already present on the worker.
CREATE OR REPLACE FUNCTION partdist.shardpg_register_onboarding_shard(p_gid bigint)
RETURNS bigint LANGUAGE plpgsql VOLATILE
SET search_path=partdist,pg_catalog,public
SET citus.override_table_visibility='false' AS $fn$
DECLARE
    v_shard_name text;
    v_local oid;
    v_registered bigint;
BEGIN
    SELECT pg_catalog.shard_name(s.logicalrelid,s.shardid) INTO v_shard_name
      FROM pg_catalog.pg_dist_shard s WHERE s.shardid=p_gid;
    IF v_shard_name IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE=format('worker has no Citus metadata for shard %s',p_gid);
    END IF;
    v_local:=pg_catalog.to_regclass(v_shard_name)::oid;
    IF v_local IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE=format('worker has no physical table for shard %s',p_gid);
    END IF;
    v_registered:=partdist.register_shard_identity(v_local);
    IF v_registered IS DISTINCT FROM p_gid THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE=format('local shard identity for %s is inconsistent',p_gid);
    END IF;
    RETURN v_registered;
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_register_onboarding_shard(bigint) FROM PUBLIC;

-- Journal rows are diagnostic and retry keys, never Raft or physical proofs.
CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_status(p_tbl regclass)
RETURNS jsonb LANGUAGE sql STABLE AS $fn$
    SELECT pg_catalog.jsonb_build_object(
        'operation_id',o.operation_id,'state',o.state,
        'table_oid',o.table_oid,'cluster_uuid',o.cluster_uuid,
        'replicas',o.requested_replicas,
        'admission_ready',false,
        'shards',coalesce((SELECT pg_catalog.jsonb_agg(
            pg_catalog.jsonb_build_object('shard_id',s.shard_id,
                'allocation_request',s.allocation_request,
                'placement_node',s.placement_node,'stage',s.stage,
                'outcome',s.outcome,'control_index',s.control_index,
                'attempts',s.attempts,'detail',s.detail)
            ORDER BY s.shard_id)
            FROM partdist.shardpg_onboarding_shard s
            WHERE s.operation_id=o.operation_id),'[]'::jsonb))
    FROM partdist.shardpg_onboarding_operation o WHERE o.table_oid=p_tbl
$fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_status(regclass) FROM PUBLIC;

-- The UUID overload remains usable if a concurrent DDL change made the
-- regclass name unavailable. It is diagnostic; it cannot authorize deletion.
CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_status(p_operation uuid)
RETURNS jsonb LANGUAGE sql STABLE AS $fn$
    SELECT partdist.shardpg_onboarding_status(o.table_oid::regclass)
      FROM partdist.shardpg_onboarding_operation o
     WHERE o.operation_id=p_operation
$fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_status(uuid) FROM PUBLIC;

-- One bounded, idempotent step per call. Remote management commands run on
-- separate Citus maintenance connections; the local journal may roll back
-- after a remote success, so each retry first observes the exact remote UUID.
-- No branch here grants votes, changes routes, removes replicas or marks the
-- table complete. The old raft_replicate_table_shards path is not called.
CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_resume(p_tbl regclass)
RETURNS jsonb LANGUAGE plpgsql VOLATILE AS $fn$
DECLARE
    op partdist.shardpg_onboarding_operation%ROWTYPE;
    shard partdist.shardpg_onboarding_shard%ROWTYPE;
    v_relfilenode oid;
    v_schema name;
    v_table_name name;
    v_leader integer;
    v_raw text;
    v_doc jsonb;
    v_state text;
    v_error text;
    v_index bigint;
    v_bootstrap_gid bigint;
    v_bootstrap_oid oid;
    v_command text;
BEGIN
    IF NOT pg_catalog.citus_is_coordinator() THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='SHARD KEY onboarding resume must use the Citus coordinator';
    END IF;
    SELECT * INTO op FROM partdist.shardpg_onboarding_operation
      WHERE table_oid=p_tbl FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='no persisted SHARD KEY onboarding operation exists for this table';
    END IF;
    IF partdist.pg_raft_cluster_uuid()::uuid IS DISTINCT FROM op.cluster_uuid THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='onboarding operation belongs to a different durable Raft cluster',
            HINT='Stop the retry and verify cluster identity on every node; never reuse this allocation UUID in a new cluster.';
    END IF;
    IF op.state IN ('activation_authorized','active') THEN
        RETURN partdist.shardpg_onboarding_status(p_tbl);
    END IF;
    SELECT c.relfilenode,n.nspname,c.relname
      INTO v_relfilenode,v_schema,v_table_name
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
     WHERE c.oid=p_tbl;
    IF v_relfilenode IS DISTINCT FROM op.table_relfilenode OR
       v_schema IS DISTINCT FROM op.table_schema OR
       v_table_name IS DISTINCT FROM op.table_name OR
       NOT EXISTS (SELECT 1 FROM pg_catalog.pg_dist_partition
                   WHERE logicalrelid=p_tbl AND partmethod='h') OR
       (SELECT count(*) FROM pg_catalog.pg_constraint
         WHERE conrelid=p_tbl AND contype='c' AND NOT convalidated
           AND conname='shardpg_onboarding_write_fence'
           AND pg_catalog.pg_get_expr(conbin,conrelid)='false')<>1 OR
       (SELECT count(*) FROM pg_catalog.pg_dist_shard WHERE logicalrelid=p_tbl)<>
       (SELECT count(*) FROM partdist.shardpg_onboarding_shard
         WHERE operation_id=op.operation_id) THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='onboarding table identity or Citus shard set changed',
            HINT='Preserve the operation and inspect table, Citus metadata and shard IDs; do not start a new allocation.';
    END IF;
    SELECT * INTO shard FROM partdist.shardpg_onboarding_shard
      WHERE operation_id=op.operation_id AND stage<>'placement_admitted'
      ORDER BY shard_id LIMIT 1 FOR UPDATE;
    IF NOT FOUND THEN
        UPDATE partdist.shardpg_onboarding_operation
           SET state='awaiting_membership',updated_at=clock_timestamp()
         WHERE operation_id=op.operation_id;
        RETURN pg_catalog.jsonb_build_object('state','awaiting_membership',
            'operation_id',op.operation_id,
            'reason','all original placements have durable initial-voter admission; requested follower membership and route readiness are still pending');
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_dist_shard s
        JOIN pg_catalog.pg_dist_placement p ON p.shardid=s.shardid
        JOIN pg_catalog.pg_dist_node n ON n.groupid=p.groupid
        WHERE s.logicalrelid=p_tbl AND s.shardid=shard.shard_id
          AND p.shardstate=1 AND n.noderole='primary' AND n.isactive
          AND n.nodename=shard.placement_host AND n.nodeport=shard.placement_port
    ) OR (SELECT count(*) FROM pg_catalog.pg_dist_placement
           WHERE shardid=shard.shard_id AND shardstate=1)<>1 OR
       NOT EXISTS (SELECT 1 FROM partdist.node_map
                    WHERE node_id=shard.placement_node
                      AND port=shard.placement_port AND status='active'
                      AND (hostname=shard.placement_host OR
                           (hostname IN ('localhost','127.0.0.1') AND
                            shard.placement_host IN ('localhost','127.0.0.1')))) THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE=format('shard %s placement changed during onboarding',shard.shard_id),
            HINT='Inspect the original Citus placement and node mapping; never reuse its allocation UUID for a new target.';
    END IF;

    v_command:=format('SELECT partdist.pg_raft_group_allocation_status(%s,%s,%L::uuid)::text',
                      shard.shard_id,shard.placement_node,shard.allocation_request::text);
    v_error:=NULL;
    v_raw:=NULL;
    v_doc:=NULL;
    BEGIN
        v_raw:=partdist.node_exec(shard.placement_node,v_command,true);
        v_doc:=v_raw::jsonb;
        v_state:=v_doc->>'state';
    EXCEPTION WHEN OTHERS THEN
        v_error:=SQLSTATE || ': ' || SQLERRM;
        v_state:=NULL;
    END;
    IF v_state IS NULL THEN
        UPDATE partdist.shardpg_onboarding_shard
           SET stage='allocation_unknown',outcome='unknown',
               detail=left(coalesce(v_error,'allocation status unavailable'),400),
               attempts=attempts+1,updated_at=clock_timestamp()
         WHERE shard_id=shard.shard_id;
        RETURN pg_catalog.jsonb_build_object('state','allocation_unknown',
            'operation_id',op.operation_id,'shard_id',shard.shard_id,
            'reason',coalesce(v_error,'allocation status unavailable'),
            'hint','Repair target connectivity, identity or PGraft compatibility; retry the same operation UUID.');
    END IF;
    IF v_state='durable_uncommitted' OR v_state='committed_projection_pending' THEN
        UPDATE partdist.shardpg_onboarding_shard
           SET stage='allocation_unknown',outcome='unknown',
               detail=v_state,attempts=attempts+1,updated_at=clock_timestamp()
         WHERE shard_id=shard.shard_id;
        RETURN pg_catalog.jsonb_build_object('state',v_state,
            'operation_id',op.operation_id,'shard_id',shard.shard_id,
            'hint','Wait for control RDL commit/projection reconciliation, then retry unchanged.');
    ELSIF v_state='not_observed_locally' THEN
        SELECT leader_node_id INTO v_leader FROM partdist.pg_raft_group_status()
         WHERE group_id=0;
        IF v_leader IS NULL OR v_leader<=0 THEN
            RETURN pg_catalog.jsonb_build_object('state','waiting_control_leader',
                'operation_id',op.operation_id,'shard_id',shard.shard_id,
                'hint','Restore the control quorum and retry the same allocation request.');
        END IF;
        v_command:=format('SELECT partdist.pg_raft_request_group_allocation(%s,%s,%L::uuid)::text',
                          shard.shard_id,shard.placement_node,
                          shard.allocation_request::text);
        v_error:=NULL;
        v_raw:=NULL;
        v_doc:=NULL;
        BEGIN
            v_raw:=partdist.node_exec(v_leader,v_command,true);
            v_doc:=v_raw::jsonb;
            v_state:=v_doc->>'state';
        EXCEPTION WHEN OTHERS THEN
            v_error:=SQLSTATE || ': ' || SQLERRM;
            v_state:=NULL;
        END;
        IF v_state IS DISTINCT FROM 'control_committed' THEN
            UPDATE partdist.shardpg_onboarding_shard
               SET stage='allocation_unknown',outcome='unknown',
                   detail=left(coalesce(v_error,v_state,'allocation request outcome unknown'),400),
                   attempts=attempts+1,updated_at=clock_timestamp()
             WHERE shard_id=shard.shard_id;
            RETURN pg_catalog.jsonb_build_object('state','allocation_unknown',
                'operation_id',op.operation_id,'shard_id',shard.shard_id,
                'reason',coalesce(v_error,v_state,'allocation request outcome unknown'),
                'hint','Query the intended worker and retry the same allocation UUID; never allocate a replacement group ID.');
        END IF;
        -- A control-leader reply is insufficient: the target must observe
        -- its own committed RDL plus the exact local projection.
        v_error:=NULL;
        v_raw:=NULL;
        v_doc:=NULL;
        BEGIN
            v_raw:=partdist.node_exec(shard.placement_node,
                format('SELECT partdist.pg_raft_group_allocation_status(%s,%s,%L::uuid)::text',
                       shard.shard_id,shard.placement_node,
                       shard.allocation_request::text),true);
            v_doc:=v_raw::jsonb;
            v_state:=v_doc->>'state';
        EXCEPTION WHEN OTHERS THEN
            v_error:=SQLSTATE || ': ' || SQLERRM;
            v_state:=NULL;
        END;
    END IF;
    IF v_state IS DISTINCT FROM 'committed_projected' THEN
        UPDATE partdist.shardpg_onboarding_shard
           SET stage='allocation_unknown',outcome='unknown',
               detail=left(coalesce(v_error,v_state,'target projection pending'),400),
               attempts=attempts+1,updated_at=clock_timestamp()
         WHERE shard_id=shard.shard_id;
        RETURN pg_catalog.jsonb_build_object('state','allocation_unknown',
            'operation_id',op.operation_id,'shard_id',shard.shard_id,
            'reason',coalesce(v_error,v_state,'target projection pending'),
            'hint','Reconcile the target control journal/projection and retry the same UUID.');
    END IF;
    BEGIN
        v_index:=(v_doc->>'control_index')::bigint;
    EXCEPTION WHEN OTHERS THEN
        v_error:=SQLSTATE || ': malformed committed allocation index: ' || SQLERRM;
        v_index:=NULL;
    END;
    IF v_index IS NULL OR v_index<=0 THEN
        UPDATE partdist.shardpg_onboarding_shard
           SET stage='allocation_unknown',outcome='unknown',
               detail=left(coalesce(v_error,'committed allocation status has no valid control index'),400),
               attempts=attempts+1,updated_at=clock_timestamp()
         WHERE shard_id=shard.shard_id;
        RETURN pg_catalog.jsonb_build_object('state','allocation_unknown',
            'operation_id',op.operation_id,'shard_id',shard.shard_id,
            'reason',coalesce(v_error,'committed allocation status has no valid control index'),
            'hint','Check PGraft binary/SQL compatibility and the target control RDL; retry the exact UUID after repair.');
    END IF;
    UPDATE partdist.shardpg_onboarding_shard
       SET stage='allocation_projected',outcome='confirmed',
           control_index=v_index,detail=NULL,
           attempts=attempts+1,updated_at=clock_timestamp()
     WHERE shard_id=shard.shard_id;

    v_error:=NULL;
    v_raw:=NULL;
    BEGIN
        v_raw:=partdist.node_exec(shard.placement_node,
            format('SELECT partdist.shardpg_register_onboarding_shard(%s)::text',
                   shard.shard_id),true);
    EXCEPTION WHEN OTHERS THEN
        v_error:=SQLSTATE || ': ' || SQLERRM;
        v_raw:=NULL;
    END;
    IF v_raw IS DISTINCT FROM shard.shard_id::text THEN
        UPDATE partdist.shardpg_onboarding_shard
           SET stage='identity_unknown',outcome='unknown',
               detail=left(coalesce(v_error,v_raw,'local shard identity unavailable'),400),
               updated_at=clock_timestamp()
         WHERE shard_id=shard.shard_id;
        RETURN pg_catalog.jsonb_build_object('state','identity_unknown',
            'operation_id',op.operation_id,'shard_id',shard.shard_id,
            'reason',coalesce(v_error,v_raw,'local shard identity unavailable'),
            'hint','Inspect the placement shard and shard_identity; retry this same operation.');
    END IF;
    v_error:=NULL;
    v_raw:=NULL;
    v_doc:=NULL;
    BEGIN
        v_raw:=partdist.node_exec(shard.placement_node,
            format('SELECT partdist.pg_raft_group_bootstrap_allocated(%s)::text',
                   shard.shard_id),true);
        v_doc:=v_raw::jsonb;
    EXCEPTION WHEN OTHERS THEN
        v_error:=SQLSTATE || ': ' || SQLERRM;
        v_doc:=NULL;
    END;
    BEGIN
        v_bootstrap_gid:=(v_doc->>'group_id')::bigint;
        v_bootstrap_oid:=(v_doc->>'local_oid')::oid;
    EXCEPTION WHEN OTHERS THEN
        v_error:=SQLSTATE || ': malformed bootstrap reply: ' || SQLERRM;
        v_bootstrap_gid:=NULL;
        v_bootstrap_oid:=NULL;
    END;
    IF coalesce(v_doc->>'state','') NOT IN ('prepared_nonvoting','initial_admitted') OR
       v_bootstrap_gid IS DISTINCT FROM shard.shard_id OR
       v_bootstrap_oid IS NULL THEN
        UPDATE partdist.shardpg_onboarding_shard
           SET stage='bootstrap_unknown',outcome='unknown',
               detail=left(coalesce(v_error,v_raw,'local bootstrap outcome unknown'),400),
               updated_at=clock_timestamp()
         WHERE shard_id=shard.shard_id;
        RETURN pg_catalog.jsonb_build_object('state','bootstrap_unknown',
            'operation_id',op.operation_id,'shard_id',shard.shard_id,
            'reason',coalesce(v_error,v_raw,'local bootstrap outcome unknown'),
            'hint','Check local RLI, initial baseline, RDL and hardstate; retry this same operation without deleting files.');
    END IF;
    -- Each node_exec is its own standalone transaction. The initial voter is
    -- admitted only after the original allocation, local incarnation and empty
    -- physical baseline have been independently validated and persisted. A lost
    -- reply is UNKNOWN; retry the same immutable allocation, never reinitialize.
    v_doc:=NULL;
    v_error:=NULL;
    BEGIN
        v_raw:=partdist.node_exec(shard.placement_node,
            format('SELECT partdist.pg_raft_group_admit_initial(%s)::text',
                   shard.shard_id),true);
        v_doc:=v_raw::jsonb;
        IF coalesce(v_doc->>'state','') <> 'initial_admitted' OR
           (v_doc->>'group_id')::bigint IS DISTINCT FROM shard.shard_id OR
           (v_doc->>'initial_voter')::integer IS DISTINCT FROM shard.placement_node OR
           (v_doc->>'local_incarnation')::bigint IS DISTINCT FROM 1::bigint THEN
            RAISE EXCEPTION USING ERRCODE='55000',
                MESSAGE='initial admission response does not match the original placement identity';
        END IF;
    EXCEPTION WHEN OTHERS THEN
        v_error:=SQLSTATE || ': ' || SQLERRM;
        v_doc:=NULL;
    END;
    IF v_doc IS NULL THEN
        UPDATE partdist.shardpg_onboarding_shard
           SET stage='admission_unknown',outcome='unknown',
               detail=left(coalesce(v_error,'initial voter admission outcome unknown'),400),
               updated_at=clock_timestamp()
         WHERE shard_id=shard.shard_id;
        RETURN pg_catalog.jsonb_build_object('state','admission_unknown',
            'operation_id',op.operation_id,'shard_id',shard.shard_id,
            'reason',coalesce(v_error,'initial voter admission outcome unknown'),
            'hint','Restore target connectivity or repair the reported RLI/baseline/RDL error, then resume this exact operation. Admission may already be durable.');
    END IF;
    UPDATE partdist.shardpg_onboarding_shard
       SET stage='placement_admitted',outcome='confirmed',detail=NULL,
           updated_at=clock_timestamp()
     WHERE shard_id=shard.shard_id;
    UPDATE partdist.shardpg_onboarding_operation
       SET state='partial',updated_at=clock_timestamp()
     WHERE operation_id=op.operation_id;
    RETURN pg_catalog.jsonb_build_object('state','initial_voter_admitted',
        'operation_id',op.operation_id,'shard_id',shard.shard_id,
        'control_index',v_index,
        'hint','Resume remaining shards, then complete learner catch-up, voter promotion and route verification. The business write fence remains until those steps are verified.');
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_resume(regclass) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_resume(p_operation uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE AS $fn$
DECLARE
    v_table oid;
BEGIN
    SELECT table_oid INTO v_table FROM partdist.shardpg_onboarding_operation
     WHERE operation_id=p_operation;
    IF v_table IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='unknown SHARD KEY onboarding operation UUID';
    END IF;
    RETURN partdist.shardpg_onboarding_resume(v_table::regclass);
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_resume(uuid) FROM PUBLIC;
