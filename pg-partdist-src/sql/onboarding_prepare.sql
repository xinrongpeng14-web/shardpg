-- Source/upgrade script for SHARD KEY preparation and initial-voter admission
-- stages. Install on each node/database with the matching pg_partdist and
-- pg_raft binaries. This script deliberately leaves protocol version 0: the
-- learner promotion, route and cleanup protocols must also be complete.

-- Native outer endpoint validates original CREATE, allocation, RLI, full
-- empty history and fresh control authority before borrowing the MVCC writer.
CREATE OR REPLACE FUNCTION partdist.pg_raft_mvcc_install_initial_receipt(bigint,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_mvcc_install_initial_receipt'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_mvcc_install_initial_receipt(bigint,uuid) FROM PUBLIC;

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
-- Initialize every original allocator before adding followers. This hint
-- only records the native endpoint's durable receipt; it never grants votes.
ALTER TABLE partdist.shardpg_onboarding_shard ADD COLUMN IF NOT EXISTS mvcc_registration jsonb;
CREATE INDEX IF NOT EXISTS shardpg_onboarding_shard_operation_idx
    ON partdist.shardpg_onboarding_shard(operation_id,shard_id);
-- PG WAL commits this logical creation receipt in the same transaction as
-- CREATE, the original fence, the immutable operation and the Citus schema.
-- It says nothing about worker physical creation or a data-group history.
CREATE TABLE IF NOT EXISTS partdist.shardpg_table_creation_receipt (
    operation_id uuid PRIMARY KEY REFERENCES partdist.shardpg_onboarding_operation(operation_id),
    table_oid oid NOT NULL,
    table_relfilenode oid NOT NULL CHECK(table_relfilenode<>0),
    cluster_uuid uuid NOT NULL,
    creation_xid xid8 NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON partdist.shardpg_onboarding_operation,
              partdist.shardpg_onboarding_shard,
              partdist.shardpg_table_creation_receipt FROM PUBLIC;

-- Citus rejects triggers on distributed tables. A NOT VALID CHECK(false) is
-- still enforced for every new tuple and Citus copies it to the physical
-- shard during empty placement creation. It remains until a separately
-- verified membership/route operation can safely admit business writes.
-- This CHECK alone does not stop TRUNCATE or DDL. The coordinator utility
-- guard blocks explicit changes to a pending table, but worker-side direct
-- shard access and less common DDL still need a durable admission guard.
-- Protocol version 0 therefore stays closed.

-- Backend-local proof only: the exact logical relation was just created by
-- the SHARD KEY utility hook in this transaction. This is not physical
-- worker history and does not grant activation or voting rights.
CREATE OR REPLACE FUNCTION partdist.shardpg_fence_context_valid(oid)
RETURNS boolean AS '$libdir/pg_partdist','partdist_shardpg_fence_context_valid'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.shardpg_fence_context_valid(oid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.shardpg_install_onboarding_fence(p_tbl oid)
RETURNS void LANGUAGE plpgsql VOLATILE AS $fn$
DECLARE
    v_name text;
BEGIN
    IF partdist.shardpg_fence_context_valid(p_tbl) IS DISTINCT FROM true THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='onboarding fence requires the original same-transaction CREATE context',
            HINT='Do not attach an onboarding fence to an existing table. Existing data requires a separately verified upgrade or logical rebuild.';
    END IF;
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
    IF partdist.shardpg_fence_context_valid(p_tbl::oid) IS DISTINCT FROM true THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='onboarding begin requires the original same-transaction CREATE context',
            HINT='Do not manufacture a creation receipt for an existing table. Use a separately verified legacy upgrade or logical rebuild.';
    END IF;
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
    INSERT INTO partdist.shardpg_table_creation_receipt
        (operation_id,table_oid,table_relfilenode,cluster_uuid,creation_xid)
    VALUES(v_operation,p_tbl,v_table.relfilenode,v_cluster,pg_catalog.pg_current_xact_id());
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
    -- Autonomous remote calls may only follow the one fixed, fresh public
    -- management statement. Direct calls and user transactions must not
    -- leave remote effects behind when their surrounding work rolls back.
    PERFORM partdist.dtx_assert_standalone_add();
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
    IF NOT EXISTS(SELECT 1 FROM partdist.shardpg_table_creation_receipt r
                   WHERE r.operation_id=op.operation_id AND r.table_oid=op.table_oid
                     AND r.table_relfilenode=op.table_relfilenode AND r.cluster_uuid=op.cluster_uuid) THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='onboarding operation lacks its original committed logical-table creation receipt',
            HINT='Keep the table and original history. Legacy tables require a separately verified upgrade or logical rebuild.';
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

-- Each follower has one durable original invitation and one durable membership
-- change request. A call which creates this row MUST return before making any
-- remote side effect; retries always reuse it after the caller commits.
CREATE OR REPLACE FUNCTION partdist.shard_mvcc_onboarding_register(bigint,uuid)
RETURNS jsonb AS '$libdir/pg_partdist','partdist_shard_mvcc_onboarding_register'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.shard_mvcc_onboarding_register(bigint,uuid) FROM PUBLIC;

CREATE TABLE IF NOT EXISTS partdist.shardpg_onboarding_follower (
 operation_id uuid NOT NULL REFERENCES partdist.shardpg_onboarding_operation(operation_id),
 shard_id bigint NOT NULL REFERENCES partdist.shardpg_onboarding_shard(shard_id),
 source_node integer NOT NULL CHECK(source_node BETWEEN 1 AND 65534),
 target_node integer NOT NULL CHECK(target_node BETWEEN 1 AND 65534 AND target_node<>source_node),
 source_identity jsonb NOT NULL,
 target_identity jsonb NOT NULL,
 invitation uuid NOT NULL DEFAULT pg_catalog.gen_random_uuid() UNIQUE,
 promotion uuid NOT NULL DEFAULT pg_catalog.gen_random_uuid() UNIQUE,
 stage text NOT NULL DEFAULT 'planned' CHECK(stage IN
  ('planned','mvcc_registered','invited','storage_prepared','baseline_committed',
   'baseline_restored','admitted','verified','joint_committed','final_committed')),
 last_result jsonb,
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(operation_id,shard_id,target_node),
 CHECK(invitation<>'00000000-0000-0000-0000-000000000000'::uuid),
 CHECK(promotion<>'00000000-0000-0000-0000-000000000000'::uuid)
);
REVOKE ALL ON partdist.shardpg_onboarding_follower FROM PUBLIC;

-- During initial admission there need not be any partition_map route yet.
-- Probe only nodes named by the durable initial placement and its follower
-- requests. An address or an SQL row by itself does not confer leadership.
CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_leader(p_operation uuid,p_shard bigint)
RETURNS integer LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE node integer;
BEGIN
 FOR node IN
  SELECT candidate FROM (
   SELECT placement_node AS candidate FROM partdist.shardpg_onboarding_shard
    WHERE operation_id=p_operation AND shard_id=p_shard
   UNION SELECT source_node FROM partdist.shardpg_onboarding_follower
    WHERE operation_id=p_operation AND shard_id=p_shard
   UNION SELECT target_node FROM partdist.shardpg_onboarding_follower
    WHERE operation_id=p_operation AND shard_id=p_shard
  ) candidates ORDER BY candidate
 LOOP
  IF partdist.node_group_status(node,p_shard,'state')='leader' THEN RETURN node; END IF;
 END LOOP;
 RETURN NULL;
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_leader(uuid,bigint) FROM PUBLIC;

-- Record the recovery UUID in a separate committed invocation BEFORE any
-- remote effect. This is a progress journal; only the original RLI and the
-- committed OP_REBASE/FULL/END authorize the physical recovery itself.
CREATE TABLE IF NOT EXISTS partdist.shardpg_onboarding_original_recovery (
 operation_id uuid NOT NULL REFERENCES partdist.shardpg_onboarding_operation(operation_id),
 shard_id bigint NOT NULL REFERENCES partdist.shardpg_onboarding_shard(shard_id),
 target_node integer NOT NULL CHECK(target_node BETWEEN 1 AND 65534),
 request_id uuid NOT NULL UNIQUE DEFAULT pg_catalog.gen_random_uuid(),
 stage text NOT NULL DEFAULT 'recorded' CHECK(stage IN ('recorded','baseline_committed','restored')),
 last_result jsonb,
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(operation_id,shard_id)
);
REVOKE ALL ON partdist.shardpg_onboarding_original_recovery FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_recover_original(p_operation uuid,p_shard bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE
 s partdist.shardpg_onboarding_shard%ROWTYPE;
 r partdist.shardpg_onboarding_original_recovery%ROWTYPE;
 leader integer; candidate integer; members jsonb; proof jsonb; answer jsonb;
 raw text; code text; message text; extra text; hint text; failures jsonb:='[]'::jsonb;
BEGIN
 -- The public resume entry already validated the fresh top-level call.
 -- Its progress-row locks can now own an XID; this private nested helper
 -- must not pretend it is another independent transaction. Every physical
 -- endpoint still runs standalone on its own authenticated connection.
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='original onboarding recovery must connect to the coordinator';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,1);
 SELECT * INTO STRICT s FROM partdist.shardpg_onboarding_shard WHERE operation_id=p_operation AND shard_id=p_shard;
 SELECT * INTO r FROM partdist.shardpg_onboarding_original_recovery WHERE operation_id=p_operation AND shard_id=p_shard FOR UPDATE;
 IF NOT FOUND THEN
  INSERT INTO partdist.shardpg_onboarding_original_recovery(operation_id,shard_id,target_node)
   VALUES(p_operation,p_shard,s.placement_node) RETURNING * INTO r;
  RETURN jsonb_build_object('state','original_recovery_request_recorded','request',r.request_id,
   'target_node',r.target_node,'remote_effect_requested',false,'source_cleanup_allowed',false);
 END IF;
 IF r.target_node<>s.placement_node THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original recovery target differs from the immutable allocation'; END IF;
 IF r.stage='restored' THEN RETURN r.last_result; END IF;
 leader:=partdist.shardpg_onboarding_leader(p_operation,p_shard);
 IF leader IS NULL THEN
  RETURN jsonb_build_object('state','original_recovery_waiting_leader','request',r.request_id,'source_cleanup_allowed',false);
 END IF;
 BEGIN
  members:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_membership_status(%s)::text',p_shard))::jsonb;
  IF members->>'phase' IS DISTINCT FROM 'stable' OR members->>'role' IS DISTINCT FROM 'leader'
     OR NOT(members->'committed_voters' @> to_jsonb(ARRAY[r.target_node])) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original recovery requires the current stable voting configuration';
  END IF;
  IF leader=r.target_node THEN
   -- A returning original can win an election before its foreign physical
   -- suffix is replayed. Transfer only to an independently verified existing
   -- voter. Neither an SQL route nor a successful transfer reply proves its
   -- recovery or the next leader; rediscover the leader on the next call.
   FOR candidate IN SELECT value::integer FROM jsonb_array_elements_text(members->'committed_voters')
                     WHERE value::integer<>r.target_node ORDER BY value::integer LOOP
    BEGIN
     proof:=partdist.node_exec(candidate,format('SELECT partdist.pg_raft_group_local_recovery_status(%s)::text',p_shard))::jsonb;
    EXCEPTION WHEN OTHERS THEN
     GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE,message=MESSAGE_TEXT,extra=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
     failures:=failures||jsonb_build_array(jsonb_build_object('node',candidate,'stage','recovery_verification',
      'sqlstate',code,'message',message,'detail',extra,'hint',hint));
     proof:=NULL;
     -- A previous primary may have stopped replay on demotion. This native
     -- entry independently proves complete retained images and the original
     -- checkpoint before durably enabling its existing replay instruction.
     -- It grants no readiness, vote or cursor; verify again next invocation.
     BEGIN
      answer:=partdist.node_exec(candidate,format('SELECT partdist.pg_raft_group_resume_verified_replay(%s)::text',p_shard))::jsonb;
      IF answer->>'state'='replay_resumed_verified_images' THEN
       RETURN answer||jsonb_build_object('request',r.request_id,'target_node',r.target_node,'candidate',candidate,
        'state','original_recovery_voter_replay_resumed','source_cleanup_allowed',false);
      END IF;
     EXCEPTION WHEN OTHERS THEN
      GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE,message=MESSAGE_TEXT,extra=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
      failures:=failures||jsonb_build_array(jsonb_build_object('node',candidate,'stage','verified_replay_resume',
       'sqlstate',code,'message',message,'detail',extra,'hint',hint));
     END;
    END;
    IF proof->>'local_recovery_verified'='true' AND proof->>'local_node'=candidate::text
       AND proof->'committed_voters'=members->'committed_voters' THEN
     raw:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_transfer_leader(%s,%s,10000)',p_shard,candidate));
     RETURN jsonb_build_object('state','original_recovery_leadership_pending','request',r.request_id,
      'target_node',r.target_node,'candidate',candidate,'reply',raw,'source_cleanup_allowed',false);
    END IF;
   END LOOP;
   RETURN jsonb_build_object('state','original_recovery_requires_healthy_voter','request',r.request_id,
    'target_node',r.target_node,'replica_diagnostics',failures,'hint','Recover an existing voter with its exact baseline and committed replay prefix; no identity, log or page was reset.','source_cleanup_allowed',false);
  ELSIF r.stage='recorded' THEN
   answer:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_prepare_original_baseline(%s,%s,%L::uuid)::text',p_shard,r.target_node,r.request_id))::jsonb;
   IF answer->>'state'='baseline_committed' THEN
    UPDATE partdist.shardpg_onboarding_original_recovery SET stage='baseline_committed',last_result=answer,updated_at=clock_timestamp()
     WHERE operation_id=p_operation AND shard_id=p_shard;
   END IF;
  ELSE
   answer:=partdist.node_exec(r.target_node,format('SELECT partdist.restore_original_replica(%s,%L::uuid,60000)::text',p_shard,r.request_id))::jsonb;
   IF answer->>'state'='original_replica_baseline_restored' THEN
    UPDATE partdist.shardpg_onboarding_original_recovery SET stage='restored',last_result=answer,updated_at=clock_timestamp()
     WHERE operation_id=p_operation AND shard_id=p_shard;
   END IF;
  END IF;
 EXCEPTION WHEN OTHERS THEN
  GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE,message=MESSAGE_TEXT,extra=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
  RETURN jsonb_build_object('state','original_recovery_pending','stage',r.stage,'request',r.request_id,
   'target_node',r.target_node,'leader_node',leader,'sqlstate',code,'message',message,'detail',extra,'hint',hint,
   'retry_same_operation',true,'source_cleanup_allowed',false);
 END;
 RETURN answer||jsonb_build_object('request',r.request_id,'target_node',r.target_node,'retry_same_operation',true,'source_cleanup_allowed',false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_recover_original(uuid,bigint) FROM PUBLIC;

-- Resume an established voter only through the native, image-verifying
-- demotion endpoint. A historical promoted flag is never cleared by SQL.
CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_resume_replay(
 p_operation uuid,p_shard bigint,p_leader integer,p_voters jsonb)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE candidate integer; answer jsonb; outcomes jsonb:='[]'::jsonb;
 code text; message text; extra text; hint text;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id')
    OR NOT EXISTS(SELECT FROM partdist.shardpg_onboarding_operation o
       JOIN partdist.shardpg_onboarding_shard s USING(operation_id)
       WHERE o.operation_id=p_operation AND o.state='awaiting_membership' AND s.shard_id=p_shard)
    OR jsonb_typeof(p_voters) IS DISTINCT FROM 'array'
    OR NOT(p_voters @> to_jsonb(ARRAY[p_leader])) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='voter replay resume requires the original pending onboarding and observed voter set';
 END IF;
 FOR candidate IN SELECT value::integer FROM jsonb_array_elements_text(p_voters)
   WHERE value::integer<>p_leader ORDER BY value::integer LOOP
  BEGIN
   answer:=partdist.node_exec(candidate,format(
    'SELECT partdist.pg_raft_group_resume_verified_replay(%s)::text',p_shard))::jsonb;
   outcomes:=outcomes||jsonb_build_array(jsonb_build_object('node',candidate,'result',answer));
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE,message=MESSAGE_TEXT,
    extra=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
   outcomes:=outcomes||jsonb_build_array(jsonb_build_object('node',candidate,
    'sqlstate',code,'message',message,'detail',extra,'hint',hint));
  END;
 END LOOP;
 RETURN jsonb_build_object('state','voter_replay_resume_observed','replicas',outcomes,
  'retry_same_operation',true,'source_cleanup_allowed',false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_resume_replay(uuid,bigint,integer,jsonb) FROM PUBLIC;

-- Advance one independently committed stage. Only the original request UUIDs
-- authorize retries; stage rows are progress hints, never consensus evidence.
CREATE OR REPLACE FUNCTION shardpg.resume_table_onboarding(p_request text)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE
SET search_path=pg_catalog,partdist AS $fn$
DECLARE
 op partdist.shardpg_onboarding_operation%ROWTYPE;
 f partdist.shardpg_onboarding_follower%ROWTYPE;
 s partdist.shardpg_onboarding_shard%ROWTYPE;
 leader integer; target integer; status jsonb; target_status jsonb; answer jsonb;
 allocation jsonb; route jsonb;
 local_obs jsonb; source_obs jsonb; target_obs jsonb; source_ident jsonb; target_ident jsonb;
 raw text; command text; next_stage text; error_code text; error_message text;
 error_detail text; error_hint text; n integer; voters integer[];
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT citus_is_coordinator() OR
    current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',
   MESSAGE='table onboarding must connect to the Citus coordinator as superuser';
 END IF;
 IF current_setting('fsync')<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='onboarding request journal requires fsync=on';
 END IF;
 PERFORM set_config('synchronous_commit','on',true);
 PERFORM pg_advisory_xact_lock(1936748897,1);
 SELECT * INTO op FROM partdist.shardpg_onboarding_operation WHERE operation_id=p_request::uuid;
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='unknown onboarding operation UUID'; END IF;
 IF op.cluster_uuid::text IS DISTINCT FROM partdist.pg_raft_cluster_uuid() THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='onboarding operation belongs to another durable cluster';
 END IF;
 IF op.state='active' THEN
  step:='table_active';detail:=partdist.shardpg_onboarding_status(op.table_oid::regclass);RETURN NEXT;RETURN;
 END IF;
 IF op.state='activation_authorized' THEN
  step:='activation_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
   'hint','Retry shardpg.activate_table using this original table.');RETURN NEXT;RETURN;
 END IF;
 IF NOT EXISTS(SELECT 1 FROM partdist.shardpg_table_creation_receipt r
                WHERE r.operation_id=op.operation_id AND r.table_oid=op.table_oid
                  AND r.table_relfilenode=op.table_relfilenode AND r.cluster_uuid=op.cluster_uuid) THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE='onboarding operation lacks its original committed logical-table creation receipt',
   HINT='Keep the table and original history. Legacy tables require a separately verified upgrade or logical rebuild.';
 END IF;
 -- This also checks the table OID/relfilenode, shard set, fence and original
 -- initial-placement identities before any follower work starts.
 IF op.state<>'awaiting_membership' THEN
  detail:=partdist.shardpg_onboarding_resume(op.operation_id);
  step:=coalesce(detail->>'state','initial_placement_pending');RETURN NEXT;RETURN;
 END IF;
 -- Only acquire a row lock after the initial-placement helper's standalone
 -- guard. A FOR UPDATE before that check would assign a top transaction XID.
 SELECT * INTO STRICT op FROM partdist.shardpg_onboarding_operation
  WHERE operation_id=p_request::uuid FOR UPDATE;
 PERFORM partdist.table_activation_manifest(op.operation_id);
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=op.table_oid AND contype='c'
   AND NOT convalidated AND conname='shardpg_onboarding_write_fence'
   AND pg_get_expr(conbin,conrelid)='false')
    OR EXISTS(SELECT 1 FROM partdist.shardpg_onboarding_shard
              WHERE operation_id=op.operation_id AND stage<>'placement_admitted') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='onboarding initial admission or write fence is missing';
 END IF;

 -- Finish native MVCC initialization on all original placements first.
 -- Otherwise unrelated singleton promotion workers repeatedly try to recover
 -- an allocator that has not been initialized, while learner admission is
 -- already changing other groups. The original allocation UUID is the only
 -- initialization/retry identity, including after a lost coordinator reply.
 FOR s IN SELECT * FROM partdist.shardpg_onboarding_shard
           WHERE operation_id=op.operation_id AND mvcc_registration IS NULL ORDER BY shard_id LOOP
  BEGIN
   answer:=partdist.node_exec(s.placement_node,format(
    'SELECT partdist.pg_raft_mvcc_install_initial_receipt(%s,%L::uuid)::text',s.shard_id,s.allocation_request))::jsonb;
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
    error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
   answer:=NULL;
  END;
  IF answer->>'state' IS DISTINCT FROM 'registration_durable' OR answer->>'group_id' IS DISTINCT FROM s.shard_id::text THEN
   step:='mvcc_registration_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
    'shard_id',s.shard_id,'source_node',s.placement_node,'allocation_request',s.allocation_request,
    'result',answer,'sqlstate',error_code,'message',error_message,'detail',error_detail,'hint',error_hint,
    'retry_same_operation',true,'source_cleanup_allowed',false);
   RETURN NEXT;RETURN;
  END IF;
  UPDATE partdist.shardpg_onboarding_shard SET mvcc_registration=answer,updated_at=clock_timestamp()
   WHERE shard_id=s.shard_id AND operation_id=op.operation_id;
  step:='mvcc_registered';detail:=jsonb_build_object('operation_id',op.operation_id,'shard_id',s.shard_id,
   'source_node',s.placement_node,'allocation_request',s.allocation_request,'result',answer,
   'retry_same_operation',true,'source_cleanup_allowed',false);
  RETURN NEXT;RETURN;
 END LOOP;

 SELECT * INTO f FROM partdist.shardpg_onboarding_follower
  WHERE operation_id=op.operation_id AND stage<>'final_committed'
  ORDER BY shard_id,target_node LIMIT 1 FOR UPDATE;
 IF NOT FOUND THEN
  -- Decide from the committed Raft membership, not address registration or
  -- the number of journal rows. Never silently accept extra voters/learners.
  FOR s IN SELECT * FROM partdist.shardpg_onboarding_shard
             WHERE operation_id=op.operation_id ORDER BY shard_id LOOP
   -- Complete the immutable local tuple-layout metadata before asking the
   -- original placement to report itself as a physically recovered primary.
   -- The strict zero-prefix inventory retains its storage fence through this
   -- RPC transaction: a missing historical directory is never recreated.
   raw:=partdist.node_exec(s.placement_node,format(
    'SELECT CASE WHEN partdist.replay_schema_ready(local_oid) THEN true '
    'WHEN (partdist.partwal_verify_prefix_inventory(local_oid,0)->>''physical_max_plsn'')::bigint=0 '
    'THEN partdist.prepare_replay_schema(local_oid) ELSE false END::text '
    'FROM partdist.shard_identity WHERE global_shard_id=%s',s.shard_id));
   IF raw IS DISTINCT FROM 'true' THEN
    step:='initial_layout_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
     'shard_id',s.shard_id,'source_node',s.placement_node,
     'hint','Recover the original tuple-layout manifest and physical prefix; no primary route or voting membership was changed.');
    RETURN NEXT;RETURN;
   END IF;
   leader:=partdist.shardpg_onboarding_leader(op.operation_id,s.shard_id);
   IF leader IS NULL THEN
    step:='waiting_data_leader';detail:=jsonb_build_object('operation_id',op.operation_id,
     'shard_id',s.shard_id,'source_node',s.placement_node,
     'hint','The original layout is prepared. Wait for election and verified physical promotion; if this persists, inspect the data-group promotion logs and restore its committed quorum. Retry this same operation.');
    RETURN NEXT;RETURN;
   END IF;
   status:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_membership_status(%s)::text',s.shard_id))::jsonb;
   allocation:=partdist.node_exec(s.placement_node,format(
    'SELECT partdist.pg_raft_group_allocation_status(%s,%s,%L::uuid)::text',
    s.shard_id,s.placement_node,s.allocation_request))::jsonb;
   IF allocation->>'state' IS DISTINCT FROM 'committed_projected'
      OR (allocation->>'control_index')::bigint IS DISTINCT FROM s.control_index
      OR status->>'generation' IS DISTINCT FROM (s.shard_id+1)::text THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='the original committed data-group allocation is unavailable or changed',
     DETAIL=jsonb_build_object('shard',s.shard_id,'allocation',allocation,'membership',status)::text,
     HINT='Retain the original group allocation and replicas; restore their matching committed control history.';
   END IF;
   SELECT to_jsonb(m) INTO route FROM partdist.partition_map m WHERE m.partition_id=s.shard_id::oid;
   IF status->>'role' IS DISTINCT FROM 'leader'
      OR status->>'leader_node' IS DISTINCT FROM leader::text
      OR route->>'primary_node' IS DISTINCT FROM leader::text
      OR route->>'primary_term' IS DISTINCT FROM status->>'current_term' THEN
    -- Data leaders report through their committed control log after the
    -- current-term and physical recovery barrier. Never synthesize a route
    -- from the original Citus placement or a stale SQL progress row.
    step:='initial_route_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
     'shard_id',s.shard_id,'allocation',allocation,'leader',leader,'membership',status,
     'route',route,'hint','Wait for the current verified data leader to report through the control quorum, then retry the same operation.');
    RETURN NEXT;RETURN;
   END IF;
   IF jsonb_typeof(status->'committed_voters') IS DISTINCT FROM 'array'
      OR jsonb_typeof(status->'learners') IS DISTINCT FROM 'array' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='shard membership response is incomplete';
   END IF;
   n:=jsonb_array_length(status->'committed_voters');
   voters:=ARRAY(SELECT value::integer FROM jsonb_array_elements_text(status->'committed_voters'));
   IF status->>'role' IS DISTINCT FROM 'leader' OR status->>'phase' IS DISTINCT FROM 'stable'
      OR status->'learners' IS DISTINCT FROM '[]'::jsonb OR n>op.requested_replicas+1
      OR NOT(status->'committed_voters' @> to_jsonb(ARRAY[s.placement_node])) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='unexpected shard membership during onboarding',
     DETAIL=jsonb_build_object('shard',s.shard_id,'membership',status)::text,
     HINT='Keep the existing operation and replicas; reconcile the actual committed membership before retrying.';
   END IF;
   IF n-1<>(SELECT count(*) FROM partdist.shardpg_onboarding_follower x
               WHERE x.operation_id=op.operation_id AND x.shard_id=s.shard_id AND x.stage='final_committed')
      OR EXISTS(SELECT 1 FROM jsonb_array_elements_text(status->'committed_voters') v
        WHERE v.value::integer<>s.placement_node AND NOT EXISTS(
         SELECT 1 FROM partdist.shardpg_onboarding_follower x
          WHERE x.operation_id=op.operation_id AND x.shard_id=s.shard_id
            AND x.target_node=v.value::integer AND x.stage='final_committed')) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='committed voters do not match the original onboarding requests',
     DETAIL=jsonb_build_object('shard',s.shard_id,'membership',status)::text,
     HINT='Preserve all copies and reconcile their original membership request history.';
   END IF;
   IF n=op.requested_replicas+1 THEN
    -- FINAL is durable history, not a perpetual physical-readiness lease.
    -- A later ordinary election/restart may leave the original voter needing
    -- replay. Resume its exact recovery UUID even when all follower journal
    -- rows already say final_committed; do not strand table activation.
    IF EXISTS(SELECT FROM partdist.shardpg_onboarding_original_recovery r
      WHERE r.operation_id=op.operation_id AND r.shard_id=s.shard_id AND r.stage<>'restored') THEN
     answer:=partdist.shardpg_onboarding_recover_original(op.operation_id,s.shard_id);
     step:='original_replica_recovery';detail:=jsonb_build_object('operation_id',op.operation_id,
      'shard_id',s.shard_id,'result',answer,'retry_same_operation',true,'source_cleanup_allowed',false);
     RETURN NEXT;RETURN;
    END IF;
    target_status:=NULL;error_message:=NULL;
    BEGIN
     target_status:=partdist.node_exec(leader,format(
       'SELECT partdist.pg_raft_group_verify_replicas(%s)::text',s.shard_id))::jsonb;
    EXCEPTION WHEN OTHERS THEN
     GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
      error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
    END;
    IF target_status->>'state' IS DISTINCT FROM 'voting_replicas_verified'
       OR target_status->'committed_voters' IS DISTINCT FROM status->'committed_voters' THEN
     answer:=NULL;
     IF error_message LIKE '%original replica requires a verified replay baseline after demotion%'
        OR error_message LIKE '%leader physical recovery proof is incomplete%' THEN
      answer:=partdist.shardpg_onboarding_recover_original(op.operation_id,s.shard_id);
     ELSIF error_message LIKE '%已升主，不再回放别人的流%' THEN
      answer:=partdist.shardpg_onboarding_resume_replay(op.operation_id,s.shard_id,leader,status->'committed_voters');
     END IF;
     step:='replica_recovery_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
      'shard_id',s.shard_id,'proof',target_status,'original_recovery',answer,
      'sqlstate',error_code,'message',error_message,'detail',error_detail,'hint',error_hint,
      'retry_same_operation',true,'source_cleanup_allowed',false);
     RETURN NEXT;RETURN;
    END IF;
   END IF;
   IF n<op.requested_replicas+1 THEN
    SELECT m.node_id INTO target FROM partdist.node_map m
     JOIN pg_dist_node d ON d.nodename=m.hostname AND d.nodeport=m.port
      AND d.isactive AND d.hasmetadata AND d.metadatasynced AND d.noderole='primary'
     WHERE m.status='active' AND m.node_id<>current_setting('pg_raft.coordinator_node_id')::integer
       AND NOT(m.node_id=ANY(voters))
       AND NOT EXISTS(SELECT 1 FROM partdist.shardpg_onboarding_follower x
         WHERE x.operation_id=op.operation_id AND x.shard_id=s.shard_id AND x.target_node=m.node_id)
     ORDER BY m.node_id LIMIT 1;
    IF target IS NULL THEN
     RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('no eligible target worker for shard %s',s.shard_id),
      HINT='Register and synchronize enough distinct workers, then retry this same onboarding operation.';
    END IF;
    source_ident:=partdist.pg_raft_registered_node_identity(leader);
    target_ident:=partdist.pg_raft_registered_node_identity(target);
    local_obs:=partdist.node_admission_observation();
    PERFORM partdist.node_admission_check_observation(local_obs,local_obs,'coordinator');
    source_obs:=partdist.node_exec(leader,'SELECT partdist.node_admission_observation()::text')::jsonb;
    PERFORM partdist.node_admission_check_observation(local_obs,source_obs,'onboarding source');
    target_obs:=partdist.node_exec(target,'SELECT partdist.node_admission_observation()::text')::jsonb;
    PERFORM partdist.node_admission_check_observation(local_obs,target_obs,'onboarding target');
    IF source_ident->>'state' IS DISTINCT FROM 'active'
       OR source_obs->'identity'->>'node_id' IS DISTINCT FROM leader::text
       OR source_obs->'identity'->>'incarnation' IS DISTINCT FROM source_ident->>'incarnation'
       OR source_obs->'identity'->>'system_identifier' IS DISTINCT FROM source_ident->>'system_identifier'
       OR source_obs->'nodes' IS DISTINCT FROM local_obs->'nodes'
       OR source_obs->'shards' IS DISTINCT FROM local_obs->'shards'
       OR target_ident->>'state' IS DISTINCT FROM 'active'
       OR target_obs->'identity'->>'node_id' IS DISTINCT FROM target::text
       OR target_obs->'identity'->>'incarnation' IS DISTINCT FROM target_ident->>'incarnation'
       OR target_obs->'identity'->>'system_identifier' IS DISTINCT FROM target_ident->>'system_identifier'
       OR target_obs->'nodes' IS DISTINCT FROM local_obs->'nodes'
       OR target_obs->'shards' IS DISTINCT FROM local_obs->'shards'
       OR ((target_obs->>'groups')::integer+
         CASE WHEN target_obs->'group_ids' @> jsonb_build_array(s.shard_id) THEN 0 ELSE 1 END)
          > (target_obs->>'max_groups')::integer THEN
     RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='onboarding target identity, metadata or capacity is not ready',
      DETAIL=jsonb_build_object('shard',s.shard_id,'target',target)::text,
      HINT='Repair the reported node identity, metadata synchronization or group capacity without replacing existing data.';
    END IF;
    INSERT INTO partdist.shardpg_onboarding_follower
      (operation_id,shard_id,source_node,target_node,source_identity,target_identity)
     VALUES(op.operation_id,s.shard_id,leader,target,source_ident,target_ident)
     RETURNING * INTO f;
    step:='follower_request_recorded';detail:=jsonb_build_object('operation_id',op.operation_id,
     'shard_id',s.shard_id,'source_node',leader,'target_node',target,
     'invitation',f.invitation,'promotion',f.promotion,
     'hint','Commit this standalone statement, then retry the same operation UUID.');
    RETURN NEXT;RETURN;
   END IF;
  END LOOP;
  step:='membership_ready';detail:=jsonb_build_object('operation_id',op.operation_id,
   'hint','Run shardpg.activate_table for the original table; activation rechecks routing, membership and every physical replica.');
  RETURN NEXT;RETURN;
 END IF;

 -- Reject identity changes even if an address is reused. The original source
 -- stays the baseline origin; a newer leader may drive verification/FINAL only.
 IF (partdist.pg_raft_registered_node_identity(f.source_node)-'ledger_commit_index')
       IS DISTINCT FROM (f.source_identity-'ledger_commit_index')
    OR (partdist.pg_raft_registered_node_identity(f.target_node)-'ledger_commit_index')
       IS DISTINCT FROM (f.target_identity-'ledger_commit_index') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='onboarding source or target registered identity changed',
   DETAIL=jsonb_build_object('shard',f.shard_id,'source',f.source_node,'target',f.target_node)::text,
   HINT='Keep both copies and the original invitation; reconcile the node incarnation before retrying.';
 END IF;
 leader:=partdist.shardpg_onboarding_leader(op.operation_id,f.shard_id);
 IF leader IS NULL THEN
  step:='waiting_data_leader';detail:=jsonb_build_object('operation_id',op.operation_id,
   'shard_id',f.shard_id,'stage',f.stage,'source_node',f.source_node,'target_node',f.target_node,
   'invitation',f.invitation,'retry_same_operation',true,'source_cleanup_allowed',false,
   'hint','Wait for the original data group to recover and elect its leader; inspect membership, identity and endpoint connectivity before retrying this unchanged request.');
  RETURN NEXT;RETURN;
 END IF;
 -- Once a recovery UUID is recorded, resume that physical request before
 -- repeating the expensive all-voter readiness scan. A later election or
 -- barrier timeout cannot hide or replace the already-started operation.
 IF EXISTS(SELECT FROM partdist.shardpg_onboarding_original_recovery r
            WHERE r.operation_id=op.operation_id AND r.shard_id=f.shard_id AND r.stage<>'restored') THEN
  answer:=partdist.shardpg_onboarding_recover_original(op.operation_id,f.shard_id);
  step:='original_replica_recovery';detail:=jsonb_build_object('operation_id',op.operation_id,
   'shard_id',f.shard_id,'result',answer,'retry_same_operation',true,'source_cleanup_allowed',false);
  RETURN NEXT;RETURN;
 END IF;
 IF f.stage IN ('planned','mvcc_registered','invited','storage_prepared','baseline_committed','baseline_restored')
    AND leader<>f.source_node THEN
  -- The table is still fenced and both exact node identities were checked
  -- above. Restore its fixed baseline source through normal log catchup and
  -- the committed-voter election protocol. Never rewrite the source identity
  -- or invitation after an uncertain remote result. A transfer response alone
  -- authorizes no baseline work: the next call rediscovers the actual leader,
  -- and every following storage/membership endpoint retains its own checks.
  BEGIN
   raw:=partdist.node_exec(leader,format(
    'SELECT partdist.pg_raft_group_transfer_leader(%s,%s,10000)',f.shard_id,f.source_node));
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
    error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
   raw:=NULL;
  END;
  step:='baseline_source_leadership_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
   'shard_id',f.shard_id,'stage',f.stage,'source_node',f.source_node,'target_node',f.target_node,
   'observed_leader',leader,'invitation',f.invitation,'transfer_result',raw,
   'sqlstate',error_code,'message',error_message,'detail',error_detail,'hint',error_hint,
   'retry_same_operation',true,'source_cleanup_allowed',false);
  RETURN NEXT;RETURN;
 END IF;
 IF f.stage IN ('admitted','verified','joint_committed') THEN
  answer:=partdist.node_exec(f.target_node,format(
   'SELECT partdist.pg_raft_group_learner_admission_status(%s,%s,%L::uuid)::text',
   f.shard_id,f.source_node,f.invitation))::jsonb;
  IF answer->>'state' IS DISTINCT FROM 'admission_recorded' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original learner admission receipt is unavailable';
  END IF;
 END IF;

 IF f.stage='planned' THEN
  SELECT * INTO STRICT s FROM partdist.shardpg_onboarding_shard
   WHERE operation_id=f.operation_id AND shard_id=f.shard_id;
  BEGIN
   -- Initialization belongs to the immutable CREATE placement, even when
   -- another committed voter now leads and supplies this learner's baseline.
   -- A learner-origin source has no original allocation receipt to observe.
   raw:=partdist.node_exec(s.placement_node,format(
    'SELECT partdist.pg_raft_mvcc_install_initial_receipt(%s,%L::uuid)::text',
    f.shard_id,s.allocation_request));
   answer:=raw::jsonb;
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
    error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
   answer:=NULL;
  END;
  IF answer->>'state' IS DISTINCT FROM 'registration_durable'
     OR answer->>'group_id' IS DISTINCT FROM f.shard_id::text THEN
   step:='mvcc_registration_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
    'shard_id',f.shard_id,'source_node',f.source_node,'target_node',f.target_node,
    'allocation_request',s.allocation_request,'invitation',f.invitation,
    'observation',answer,'sqlstate',error_code,'message',error_message,
    'detail',error_detail,'hint',error_hint,'retry_same_operation',true,'source_cleanup_allowed',false);
   RETURN NEXT;RETURN;
  END IF;
  UPDATE partdist.shardpg_onboarding_follower SET stage='mvcc_registered',
   last_result=answer,updated_at=clock_timestamp()
   WHERE operation_id=f.operation_id AND shard_id=f.shard_id AND target_node=f.target_node;
  step:='mvcc_registered';detail:=jsonb_build_object('operation_id',op.operation_id,
   'shard_id',f.shard_id,'source_node',f.source_node,'target_node',f.target_node,
   'allocation_request',s.allocation_request,'invitation',f.invitation,'result',answer,
   'retry_same_operation',true,'source_cleanup_allowed',false);
  RETURN NEXT;RETURN;
 END IF;
 CASE f.stage
 WHEN 'mvcc_registered' THEN
  target:=f.source_node;
  command:=format('SELECT to_jsonb(partdist.pg_raft_group_add_learner(%s,%s,%L::uuid))::text',
   f.shard_id,f.target_node,f.invitation);
  next_stage:='invited';
 WHEN 'invited' THEN
  target:=f.target_node;
  command:=format('SELECT partdist.prepare_learner_storage(%s,%s,%L::uuid)::text',
   f.shard_id,f.source_node,f.invitation);
  next_stage:='storage_prepared';
 WHEN 'storage_prepared' THEN
  target:=f.source_node;
  command:=format('SELECT partdist.pg_raft_group_prepare_learner_baseline(%s,%s,%L::uuid)::text',
   f.shard_id,f.target_node,f.invitation);
  next_stage:='baseline_committed';
 WHEN 'baseline_committed' THEN
  target:=f.target_node;
  command:=format('SELECT partdist.restore_learner_baseline(%s,%s,%L::uuid,120000)::text',
   f.shard_id,f.source_node,f.invitation);
  next_stage:='baseline_restored';
 WHEN 'baseline_restored' THEN
  target:=f.target_node;
  command:=format('SELECT partdist.pg_raft_group_admit_learner(%s,%s,%L::uuid)::text',
   f.shard_id,f.source_node,f.invitation);
  next_stage:='admitted';
 WHEN 'admitted' THEN
  target:=leader;
  command:=format('SELECT partdist.pg_raft_group_verify_learner(%s,%s)::text',f.shard_id,f.target_node);
  next_stage:='verified';
 WHEN 'verified' THEN
  target:=leader;
  command:=format('SELECT partdist.pg_raft_group_promote_learner(%s,%s,%L::uuid)::text',
   f.shard_id,f.target_node,f.promotion);
  next_stage:='joint_committed';
 WHEN 'joint_committed' THEN
  target:=leader;
  command:=format('SELECT partdist.pg_raft_group_finalize(%s,%L::uuid)::text',f.shard_id,f.promotion);
  next_stage:='final_committed';
 ELSE RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='invalid follower onboarding stage';
 END CASE;
 BEGIN
  raw:=partdist.node_exec(target,command);
 EXCEPTION WHEN OTHERS THEN
  GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
   error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
 END;
 -- A lost membership reply is resolved by observing the exact original
 -- request. A positive SQL return alone is not a committed configuration.
 IF f.stage IN ('verified','joint_committed') THEN
  BEGIN
   answer:=partdist.node_exec(leader,format(
    'SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',
    f.shard_id,f.promotion))::jsonb;
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
    error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
  END;
  IF answer->>'target_node' IS DISTINCT FROM f.target_node::text OR answer->>'origin_event' IS DISTINCT FROM '2'
     OR (f.stage='verified' AND coalesce(answer->>'state','') NOT IN ('joint_committed','final_committed'))
     OR (f.stage='joint_committed' AND answer->>'state' IS DISTINCT FROM 'final_committed') THEN
   answer:=NULL;
  END IF;
 ELSIF f.stage='mvcc_registered' THEN
  IF raw ~ '^[1-9][0-9]*$' THEN answer:=jsonb_build_object('invitation_index',raw::bigint); END IF;
 ELSE
  BEGIN answer:=raw::jsonb; EXCEPTION WHEN OTHERS THEN answer:=NULL; END;
  IF (f.stage='invited' AND coalesce(answer->>'state','') NOT IN ('empty_schema_prepared','previously_admitted_storage'))
     OR (f.stage='storage_prepared' AND answer->>'state' IS DISTINCT FROM 'baseline_committed')
     OR (f.stage='baseline_committed' AND answer->>'state' IS DISTINCT FROM 'baseline_restored_nonvoting')
     OR (f.stage='baseline_restored' AND answer->>'state' IS DISTINCT FROM 'learner_admitted')
     OR (f.stage='admitted' AND answer->>'state' IS DISTINCT FROM 'learner_verified') THEN answer:=NULL; END IF;
 END IF;
 IF answer IS NULL THEN
  step:='pending';detail:=jsonb_build_object('operation_id',op.operation_id,'shard_id',f.shard_id,
   'source_node',f.source_node,'target_node',f.target_node,'stage',f.stage,
   'invitation',f.invitation,'promotion',f.promotion,'remote_reply',raw,
   'sqlstate',error_code,'message',error_message,'detail',error_detail,'hint',error_hint,
   'retry_same_operation',true,'source_cleanup_allowed',false);
  RETURN NEXT;RETURN;
 END IF;
 IF next_stage='final_committed' THEN
  BEGIN
   status:=nullif(partdist.node_exec(leader,format('SELECT partdist.pg_raft_membership_status(%s)::text',f.shard_id)),'')::jsonb;
   target_status:=nullif(partdist.node_exec(f.target_node,format('SELECT partdist.pg_raft_membership_status(%s)::text',f.shard_id)),'')::jsonb;
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
    error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
   status:=NULL;target_status:=NULL;
  END;
  IF status->>'role' IS DISTINCT FROM 'leader' OR status->>'phase' IS DISTINCT FROM 'stable'
     OR target_status->>'phase' IS DISTINCT FROM 'stable'
     OR status->'committed_voters' IS DISTINCT FROM target_status->'committed_voters'
     OR NOT(status->'committed_voters' @> to_jsonb(ARRAY[f.target_node]))
     OR target_status->>'local_voter' IS DISTINCT FROM 'true' THEN
   step:='final_configuration_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
    'shard_id',f.shard_id,'leader_status',status,'target_status',target_status,'request',answer,
    'stage','final_configuration_observation','sqlstate',error_code,'message',error_message,
    'detail',error_detail,'retry_same_operation',true,'source_cleanup_allowed',false,
    'hint','The final record may already be committed. Retry this same operation after the target catches up.');
   RETURN NEXT;RETURN;
  END IF;
  -- This independent RPC verifies the leader's committed/applied prefix and
  -- every current voter's physical replay position, not only membership.
  BEGIN
   target_status:=partdist.node_exec(leader,format(
    'SELECT partdist.pg_raft_group_verify_replicas(%s)::text',f.shard_id))::jsonb;
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
    error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
   target_status:=NULL;
  END;
  IF target_status->>'state' IS DISTINCT FROM 'voting_replicas_verified'
     OR target_status->'committed_voters' IS DISTINCT FROM status->'committed_voters' THEN
   IF error_message LIKE '%original replica requires a verified replay baseline after demotion%'
      OR error_message LIKE '%leader physical recovery proof is incomplete%' THEN
    answer:=answer||jsonb_build_object('original_recovery',
     partdist.shardpg_onboarding_recover_original(op.operation_id,f.shard_id));
   ELSIF error_message LIKE '%已升主，不再回放别人的流%' THEN
    answer:=answer||jsonb_build_object('voter_replay',
     partdist.shardpg_onboarding_resume_replay(op.operation_id,f.shard_id,leader,status->'committed_voters'));
   END IF;
   step:='replica_recovery_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
    'shard_id',f.shard_id,'request',answer,'proof',target_status,'sqlstate',error_code,
    'message',error_message,'detail',error_detail,'hint',error_hint,
    'retry_same_operation',true,'source_cleanup_allowed',false);
   RETURN NEXT;RETURN;
  END IF;
  answer:=answer||jsonb_build_object('replica_proof',target_status);
 END IF;
 UPDATE partdist.shardpg_onboarding_follower SET stage=next_stage,last_result=answer,updated_at=clock_timestamp()
  WHERE operation_id=f.operation_id AND shard_id=f.shard_id AND target_node=f.target_node;
 step:=next_stage;detail:=jsonb_build_object('operation_id',op.operation_id,'shard_id',f.shard_id,
  'source_node',f.source_node,'target_node',f.target_node,'invitation',f.invitation,
  'promotion',f.promotion,'result',answer,'retry_same_operation',true,'source_cleanup_allowed',false);
 RETURN NEXT;
END $fn$;
REVOKE ALL ON FUNCTION shardpg.resume_table_onboarding(text) FROM PUBLIC;

-- Internal worker protocol endpoints. The C implementation refuses operation
-- until a compatible, authenticated and durable admission provider is loaded.
CREATE OR REPLACE FUNCTION partdist.worker_create_begin(uuid) RETURNS void
AS '$libdir/pg_partdist', 'partdist_worker_create_begin' LANGUAGE C STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.worker_create_finish(uuid) RETURNS void
AS '$libdir/pg_partdist', 'partdist_worker_create_finish' LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.worker_create_begin(uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.worker_create_finish(uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.worker_create_capabilities() RETURNS jsonb
AS '$libdir/pg_partdist', 'partdist_worker_create_capabilities' LANGUAGE C VOLATILE;
REVOKE ALL ON FUNCTION partdist.worker_create_capabilities() FROM PUBLIC;

-- PG-transactional half of an authenticated, committed DB_BIND. The control
-- provider is mandatory; old filesets cannot synthesize this identity.
CREATE TABLE IF NOT EXISTS partdist.managed_database_identity (
 singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
 database_uuid uuid NOT NULL, cluster_uuid uuid NOT NULL,
 database_oid oid NOT NULL, database_name name NOT NULL,
 node_id integer NOT NULL CHECK (node_id BETWEEN 1 AND 65534),
 system_identifier numeric(20,0) NOT NULL CHECK (system_identifier > 0),
 node_incarnation uuid NOT NULL, bind_request uuid NOT NULL,
 control_index bigint NOT NULL CHECK (control_index > 0),
 control_term bigint NOT NULL CHECK (control_term > 0)
);
REVOKE ALL ON TABLE partdist.managed_database_identity FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.verified_managed_database_binding(uuid)
RETURNS jsonb AS '$libdir/pg_partdist','partdist_verified_managed_database_binding'
LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.verified_managed_database_binding(uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.install_managed_database_binding(request uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE AS $dbbind$
DECLARE proof jsonb;
BEGIN
 proof := partdist.verified_managed_database_binding(request);
 INSERT INTO partdist.managed_database_identity(singleton,database_uuid,cluster_uuid,
   database_oid,database_name,node_id,system_identifier,node_incarnation,
   bind_request,control_index,control_term)
 VALUES (true,(proof->>'database')::uuid,(proof->>'cluster')::uuid,
   (proof->>'database_oid')::oid,current_database(),(proof->>'node_id')::integer,
   (proof->>'system_identifier')::numeric,(proof->>'node_incarnation')::uuid,
   request,(proof->>'control_index')::bigint,(proof->>'control_term')::bigint)
 ON CONFLICT (singleton) DO NOTHING;
 IF NOT EXISTS (SELECT 1 FROM partdist.managed_database_identity i WHERE i.singleton
   AND i.database_uuid=(proof->>'database')::uuid AND i.cluster_uuid=(proof->>'cluster')::uuid
   AND i.database_oid=(proof->>'database_oid')::oid AND i.database_name=current_database()
   AND i.node_id=(proof->>'node_id')::integer AND i.system_identifier=(proof->>'system_identifier')::numeric
   AND i.node_incarnation=(proof->>'node_incarnation')::uuid AND i.bind_request=request
   AND i.control_index=(proof->>'control_index')::bigint AND i.control_term=(proof->>'control_term')::bigint) THEN
  RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='managed database identity conflicts with existing history',
   HINT='Preserve this database and its original binding; use the verified recovery or retirement process.';
 END IF;
 RETURN proof;
END $dbbind$;
REVOKE ALL ON FUNCTION partdist.install_managed_database_binding(uuid) FROM PUBLIC;

-- This row is inserted only inside the worker's original physical CREATE
-- transaction. It proves neither current authorization nor complete history.
CREATE TABLE IF NOT EXISTS partdist.shardpg_worker_creation_receipt (
    operation uuid PRIMARY KEY,
    cluster uuid NOT NULL,
    database_uuid uuid NOT NULL,
    allocation uuid NOT NULL,
    source_incarnation uuid NOT NULL,
    target_incarnation uuid NOT NULL,
    shard_id bigint NOT NULL,
    data_group bigint NOT NULL,
    group_generation bigint NOT NULL,
    local_incarnation bigint NOT NULL,
    source_system_identifier bigint NOT NULL,
    target_system_identifier bigint NOT NULL,
    control_index bigint NOT NULL,
    control_term bigint NOT NULL,
    -- high 32 bits: source node; low 32 bits: target node
    node_pair bigint NOT NULL,
    database_oid oid NOT NULL,
    relation_oid oid NOT NULL,
    tablespace_oid oid NOT NULL,
    locator_database_oid oid NOT NULL,
    relfilenumber oid NOT NULL,
    control_digest bytea NOT NULL CHECK (octet_length(control_digest) = 32),
    source_principal text NOT NULL,
    source_session_role text NOT NULL,
    creation_xid xid NOT NULL,
    source_auth_method integer NOT NULL CHECK (source_auth_method IN (1,2)),
    schema_name text NOT NULL,
    relation_name text NOT NULL
);
REVOKE ALL ON partdist.shardpg_worker_creation_receipt FROM PUBLIC;
