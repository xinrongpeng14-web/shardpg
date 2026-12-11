-- Durable evidence that a local pair's terminal marker reached its quorum.
CREATE TABLE IF NOT EXISTS partdist.dtx_pair_receipt (
    gxid bigint NOT NULL, shard oid NOT NULL, sxid bigint NOT NULL,
    verdict integer NOT NULL CHECK (verdict IN (1,2)), commit_ts bigint NOT NULL,
    dtxid bigint NOT NULL, PRIMARY KEY(gxid,shard,sxid));
REVOKE ALL ON partdist.dtx_pair_receipt FROM PUBLIC;

-- Install on every node after rebuilding Citus with citus-0004 and pg_partdist.
-- The route table lives on the TSO/router. It records only a write-once route;
-- participants, votes and the prepare state machine live on the chosen shard.
CREATE TABLE IF NOT EXISTS partdist.dtx_route (
    gxid bigint PRIMARY KEY CHECK (gxid > 0),
    coord_gsid bigint NOT NULL CHECK (coord_gsid > 0)
);
-- Raft kind 6 is an irrevocable COMMIT without a timestamp. This index is
-- rebuilt on every coordinator replica; it is never a visibility decision.
CREATE TABLE IF NOT EXISTS partdist.dtx_commit_decided (
    dtxid bigint PRIMARY KEY,
    coord_gsid bigint NOT NULL,
    participants bigint[] NOT NULL CHECK(cardinality(participants)>0),
    decided_plsn bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS partdist.dtx_decision_replay (
    coord_gsid bigint PRIMARY KEY,
    plsn bigint NOT NULL DEFAULT 0
);

CREATE OR REPLACE FUNCTION partdist.dtx_ctrl_needs_reindex(oid, bigint) RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_dtx_ctrl_needs_reindex' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_ctrl_mark_replayed(oid, bigint) RETURNS void
AS '$libdir/pg_partdist', 'partdist_dtx_ctrl_mark_replayed' LANGUAGE c STRICT VOLATILE;

-- SQL indexes and this cursor commit together. The shared Raft apply cursor
-- alone is insufficient: its advance survives a rollback of the SQL indexes.
-- Called under the coordinator's replication claim, with a committed bound.
CREATE OR REPLACE FUNCTION partdist.dtx_reindex_committed(
    p_coord bigint,p_oid oid,p_upto bigint) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE from_plsn bigint; r record;
BEGIN
    IF NOT partdist.dtx_ctrl_needs_reindex(p_oid, p_upto) THEN RETURN; END IF;
    INSERT INTO partdist.dtx_decision_replay(coord_gsid) VALUES(p_coord) ON CONFLICT DO NOTHING;
    SELECT plsn INTO from_plsn FROM partdist.dtx_decision_replay
      WHERE coord_gsid=p_coord FOR UPDATE;
    IF p_upto <= from_plsn THEN
        PERFORM partdist.dtx_ctrl_mark_replayed(p_oid, from_plsn);
        RETURN;
    END IF;
    FOR r IN SELECT g AS plsn,d.* FROM generate_series(from_plsn+1,p_upto) g
             CROSS JOIN LATERAL partdist.partwal_read_dtx_record(p_oid,g) d
             WHERE d.kind IN (2,5,6,7,8,9,10) ORDER BY g
    LOOP
        IF r.coord_gsid<>p_coord THEN RAISE EXCEPTION 'decision in wrong coordinator stream'; END IF;
        IF r.kind IN (7,8,9,10) THEN
            PERFORM partdist.dtx_meta_apply(p_coord,r.dtxid,r.kind,r.participants);
        ELSIF r.kind=6 THEN
            IF r.verdict<>1 OR r.commit_ts<>0 THEN RAISE EXCEPTION 'invalid COMMIT decision'; END IF;
            INSERT INTO partdist.dtx_commit_decided(dtxid,coord_gsid,participants,decided_plsn)
              VALUES(r.dtxid,p_coord,r.participants,r.plsn) ON CONFLICT DO NOTHING;
        ELSIF r.kind=2 THEN
            INSERT INTO partdist.dtx_decision(dtxid,coord_gsid,verdict,commit_ts,participants,decided_plsn)
              VALUES(r.dtxid,p_coord,r.verdict,r.commit_ts,r.participants,r.plsn) ON CONFLICT DO NOTHING;
            IF EXISTS(SELECT FROM partdist.dtx_ddl_shard WHERE group_id=p_coord) THEN
                INSERT INTO partdist.dtx_ddl_outcome(dtxid,coord_gsid,verdict,commit_ts)
                  VALUES(r.dtxid,p_coord,r.verdict,r.commit_ts) ON CONFLICT DO NOTHING;
            END IF;
        ELSE
            DELETE FROM partdist.dtx_decision WHERE dtxid=r.dtxid;
            DELETE FROM partdist.dtx_commit_decided WHERE dtxid=r.dtxid;
            IF EXISTS(SELECT FROM partdist.dtx_ddl_shard WHERE group_id=p_coord) THEN
                DELETE FROM partdist.dtx_coord_branch WHERE dtxid=r.dtxid;
                DELETE FROM partdist.dtx_coord_tx WHERE dtxid=r.dtxid;
            END IF;
        END IF;
    END LOOP;
    UPDATE partdist.dtx_decision_replay SET plsn=greatest(plsn,p_upto) WHERE coord_gsid=p_coord;
    PERFORM partdist.dtx_ctrl_mark_replayed(p_oid, greatest(from_plsn, p_upto));
END $$;
CREATE TABLE IF NOT EXISTS partdist.dtx_coord_tx (
    dtxid bigint PRIMARY KEY,
    coord_gsid bigint NOT NULL,
    phase text NOT NULL DEFAULT 'OPEN' CHECK (phase IN ('OPEN','PREPARE','COMMITTING','ABORT')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS partdist.dtx_coord_branch (
    dtxid bigint NOT NULL REFERENCES partdist.dtx_coord_tx(dtxid),
    gid text NOT NULL,
    hostname text NOT NULL,
    port integer NOT NULL,
    gsids bigint[] NOT NULL CHECK (cardinality(gsids) > 0),
    vote boolean,
    PRIMARY KEY(dtxid,gid)
);
CREATE TABLE IF NOT EXISTS partdist.dtx_dispatch_cursor (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    last_id bigint NOT NULL DEFAULT 0
);
INSERT INTO partdist.dtx_dispatch_cursor(singleton) VALUES(true) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS partdist.dtx_dispatch_done (
    dtxid bigint PRIMARY KEY
);

CREATE OR REPLACE FUNCTION partdist.dtx_rpc(text,integer,text) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_rpc' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_rpc_parallel_bool(text[],integer[],text) RETURNS integer
AS '$libdir/pg_partdist', 'partdist_dtx_rpc_parallel_bool' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_tso_rpc(text) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_tso_rpc' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_self(text) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_self' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_commit_ts() RETURNS bigint
AS '$libdir/pg_partdist', 'partdist_dtx_commit_ts' LANGUAGE c VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_pending_exists(bigint) RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_dtx_pending_exists' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_coord_notify(bigint) RETURNS void
AS '$libdir/pg_partdist', 'partdist_dtx_coord_notify' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_coord_wait(bigint, integer) RETURNS void
AS '$libdir/pg_partdist', 'partdist_dtx_coord_wait' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_wait_votes(bigint, integer) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_wait_votes' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_votes_latest(bigint) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_votes_latest' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.shard_is_prepared(oid,bigint) RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_shard_is_prepared' LANGUAGE c STRICT VOLATILE;
COMMENT ON FUNCTION partdist.shard_clog_status(oid,bigint) IS
    'Shard-local clog: 0=IN_PROGRESS (including prepared transactions), 2=COMMITTED, 3=ABORTED. Two-phase membership is independent; numeric codes retain the existing disk format.';
CREATE OR REPLACE FUNCTION partdist.dtx_branch_begin(text) RETURNS void
AS '$libdir/pg_partdist', 'partdist_dtx_branch_begin' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_branch_try_1pc() RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_dtx_branch_try_1pc' LANGUAGE c VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_branch_ready() RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_dtx_branch_ready' LANGUAGE c VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_branch_ready_fast(bigint, text, integer, boolean) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_branch_ready_fast' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_route_shmem_publish(bigint, bigint) RETURNS bigint
AS '$libdir/pg_partdist', 'partdist_dtx_route_shmem_publish' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_route_shmem_lookup(bigint) RETURNS bigint
AS '$libdir/pg_partdist', 'partdist_dtx_route_shmem_lookup' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_route_shmem_release(bigint, bigint, boolean) RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_dtx_route_shmem_release' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_coord_shmem_enlist(bigint, bigint, text, text, integer, bigint[], bigint) RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_dtx_coord_shmem_enlist' LANGUAGE c VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_coord_shmem_seal(bigint) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_coord_shmem_seal' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_coord_shmem_cmd(bigint, text) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_coord_shmem_cmd' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_coord_shmem_vote(bigint, text, boolean) RETURNS integer
AS '$libdir/pg_partdist', 'partdist_dtx_coord_shmem_vote' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_coord_shmem_enter_committing(bigint) RETURNS integer
AS '$libdir/pg_partdist', 'partdist_dtx_coord_shmem_enter_committing' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_coord_shmem_targets(bigint) RETURNS text[]
AS '$libdir/pg_partdist', 'partdist_dtx_coord_shmem_targets' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_coord_shmem_complete(bigint[]) RETURNS integer
AS '$libdir/pg_partdist', 'partdist_dtx_coord_shmem_complete' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_coord_shmem_min_open() RETURNS bigint
AS '$libdir/pg_partdist', 'partdist_dtx_coord_shmem_min_open' LANGUAGE c VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_coord_shmem_aborted()
RETURNS TABLE(dtxid bigint, coord_gsid bigint, shards bigint[])
AS '$libdir/pg_partdist', 'partdist_dtx_coord_shmem_aborted' LANGUAGE c VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_coord_shmem_stale(integer)
RETURNS TABLE(dtxid bigint, coord_gsid bigint, phase text, created_at timestamptz,
              gid text, hostname text, port integer, native_fullxid bigint,
              vote boolean, shards bigint[])
AS '$libdir/pg_partdist', 'partdist_dtx_coord_shmem_stale' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE PROCEDURE partdist.dtx_handoff() LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'dtx_handoff requires the pg_partdist utility hook';
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_route_claim(p_xid bigint, p_shard bigint)
RETURNS bigint LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $$
DECLARE chosen bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(p_xid);
    IF EXISTS(SELECT FROM partdist.dtx_business_first WHERE gxid=p_xid) THEN
        RAISE EXCEPTION 'business first registration requires its native witness';
    END IF;
    INSERT INTO partdist.dtx_route AS r(gxid,coord_gsid) VALUES(p_xid,p_shard)
    ON CONFLICT(gxid) DO UPDATE SET coord_gsid=r.coord_gsid RETURNING coord_gsid INTO chosen;
    RETURN chosen;
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_enlist(p_xid bigint, p_coord bigint,
    p_gid text, p_host text, p_port integer, p_shards bigint[])
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE t partdist.dtx_coord_tx; old partdist.dtx_coord_branch;
BEGIN
    IF EXISTS(SELECT FROM partdist.dtx_ddl_shard WHERE group_id=p_coord) THEN
        RETURN partdist.dtx_enlist_native(p_xid,p_coord,p_gid,p_host,p_port,p_shards,NULL);
    END IF;
    IF EXISTS(SELECT FROM partdist.dtx_decision WHERE dtxid=p_xid)
       OR EXISTS(SELECT FROM partdist.dtx_commit_decided WHERE dtxid=p_xid)
       OR EXISTS(SELECT FROM partdist.dtx_dispatch_done WHERE dtxid=p_xid) THEN
        RAISE EXCEPTION 'transaction already decided' USING ERRCODE='40001';
    END IF;
    IF NOT EXISTS(SELECT FROM partdist.dtx_coord_tx WHERE dtxid=p_xid) THEN
        IF partdist.dtx_coord_shmem_enlist(p_xid,p_coord,p_gid,p_host,p_port,p_shards,NULL) THEN
            RETURN true;
        END IF;
        IF partdist.dtx_coord_shmem_targets(p_xid) IS NOT NULL THEN
            RAISE EXCEPTION 'coordinator shmem branch capacity exceeded' USING ERRCODE='40001';
        END IF;
    END IF;
    IF NOT EXISTS (SELECT FROM partdist.pg_raft_group_status()
                   WHERE group_id=p_coord AND state='leader') THEN
        RAISE EXCEPTION 'this node is not the coordinator shard leader';
    END IF;
    INSERT INTO partdist.dtx_coord_tx(dtxid,coord_gsid) VALUES(p_xid,p_coord)
    ON CONFLICT DO NOTHING;
    SELECT * INTO STRICT t FROM partdist.dtx_coord_tx WHERE dtxid=p_xid FOR UPDATE;
    IF t.coord_gsid <> p_coord OR t.phase <> 'OPEN' THEN
        RAISE EXCEPTION 'coordinator changed or participant set already sealed';
    END IF;
    SELECT * INTO old FROM partdist.dtx_coord_branch WHERE dtxid=p_xid AND gid=p_gid;
    IF FOUND AND (old.hostname <> p_host OR old.port <> p_port OR
                  NOT (old.gsids <@ p_shards)) THEN
        RAISE EXCEPTION 'branch identity changed or shard set shrank';
    END IF;
    INSERT INTO partdist.dtx_coord_branch(dtxid,gid,hostname,port,gsids)
    VALUES(p_xid,p_gid,p_host,p_port,p_shards)
    ON CONFLICT(dtxid,gid) DO UPDATE SET gsids=EXCLUDED.gsids;
    RETURN true;
END $$;

-- Runs in an autonomous transaction. The row lock serializes enlistment and
-- sealing: after this commits, no new participant may silently join.
CREATE OR REPLACE FUNCTION partdist.dtx_seal(p_xid bigint)
RETURNS jsonb LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE t partdist.dtx_coord_tx; shards bigint[]; sh_plan text;
BEGIN
    sh_plan := partdist.dtx_coord_shmem_seal(p_xid);
    IF sh_plan IS NOT NULL THEN
        RETURN sh_plan::jsonb;
    END IF;
    SELECT * INTO STRICT t FROM partdist.dtx_coord_tx WHERE dtxid=p_xid;
    IF EXISTS(SELECT FROM partdist.dtx_ddl_shard WHERE group_id=t.coord_gsid) THEN
        PERFORM partdist.dtx_meta_event(t.coord_gsid,p_xid,9,NULL);
    END IF;
    SELECT * INTO STRICT t FROM partdist.dtx_coord_tx WHERE dtxid=p_xid FOR UPDATE;
    IF t.phase='ABORT' THEN RAISE EXCEPTION 'transaction already aborted'; END IF;
    IF NOT EXISTS (SELECT FROM partdist.pg_raft_group_status()
                   WHERE group_id=t.coord_gsid AND state='leader') THEN
        RAISE EXCEPTION 'coordinator lost leadership before prepare';
    END IF;
    SELECT array_agg(DISTINCT s ORDER BY s) INTO shards
    FROM partdist.dtx_coord_branch b CROSS JOIN LATERAL unnest(b.gsids) s
    WHERE b.dtxid=p_xid;
    IF coalesce(cardinality(shards),0)=0 OR NOT t.coord_gsid=ANY(shards) THEN
        RAISE EXCEPTION 'coordinator has no complete participant set';
    END IF;
    UPDATE partdist.dtx_coord_tx SET phase='PREPARE' WHERE dtxid=p_xid AND phase<>'COMMITTING';
    PERFORM partdist.dtx_coord_notify(p_xid);
    RETURN jsonb_build_object('coord',t.coord_gsid,'shards',to_jsonb(shards));
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_enter_committing(p_xid bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE phase_now text; sh_rc integer;
BEGIN
    sh_rc := partdist.dtx_coord_shmem_enter_committing(p_xid);
    IF sh_rc >= 0 THEN
        RETURN sh_rc = 1;
    END IF;
    SELECT phase INTO STRICT phase_now FROM partdist.dtx_coord_tx WHERE dtxid=p_xid FOR UPDATE;
    IF phase_now='ABORT' THEN RETURN false; END IF;
    IF phase_now NOT IN ('PREPARE','COMMITTING') THEN
        RAISE EXCEPTION 'cannot enter COMMITTING from phase %', phase_now;
    END IF;
    IF phase_now <> 'COMMITTING' THEN
        UPDATE partdist.dtx_coord_tx SET phase='COMMITTING' WHERE dtxid=p_xid;
    END IF;
    RETURN true;
END $$;
REVOKE ALL ON FUNCTION partdist.dtx_enter_committing(bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.dtx_enter_and_choose_commit(p_coord bigint, p_xid bigint, p_shards bigint[])
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
BEGIN
    IF NOT partdist.dtx_enter_committing(p_xid) THEN
        RAISE EXCEPTION 'transaction already aborted';
    END IF;
    RETURN partdist.dtx_choose_commit(p_coord, p_xid, p_shards);
END $$;
REVOKE ALL ON FUNCTION partdist.dtx_enter_and_choose_commit(bigint, bigint, bigint[]) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.dtx_branch_command(p_xid bigint,p_gid text)
RETURNS text LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $$
    SELECT coalesce(
        partdist.dtx_coord_shmem_cmd(p_xid, p_gid),
        (SELECT CASE WHEN t.phase='COMMITTING' THEN 'PREPARE' ELSE t.phase END
         FROM partdist.dtx_coord_tx t JOIN partdist.dtx_coord_branch b USING(dtxid)
         WHERE t.dtxid=p_xid AND b.gid=p_gid)
    )
$$;

CREATE OR REPLACE FUNCTION partdist.dtx_vote(p_xid bigint,p_gid text,p_ok boolean)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE phase_now text; sh_rc integer;
BEGIN
    sh_rc := partdist.dtx_coord_shmem_vote(p_xid, p_gid, p_ok);
    IF sh_rc <> 0 THEN
        RETURN sh_rc > 0;
    END IF;
    IF EXISTS(SELECT FROM partdist.dtx_coord_tx t JOIN partdist.dtx_ddl_shard d ON d.group_id=t.coord_gsid WHERE t.dtxid=p_xid) THEN
        PERFORM partdist.dtx_meta_event((SELECT coord_gsid FROM partdist.dtx_coord_tx WHERE dtxid=p_xid),p_xid,8,
            ARRAY[split_part(p_gid,'_',5)::bigint,CASE WHEN p_ok THEN 1::bigint ELSE 0::bigint END]);
        PERFORM partdist.dtx_coord_notify(p_xid);
        RETURN true;
    END IF;
    SELECT phase INTO STRICT phase_now FROM partdist.dtx_coord_tx WHERE dtxid=p_xid FOR UPDATE;
    IF phase_now='ABORT' THEN RETURN false; END IF;
    IF p_ok AND phase_now NOT IN ('PREPARE','COMMITTING') THEN RAISE EXCEPTION 'unexpected prepare vote'; END IF;
    UPDATE partdist.dtx_coord_branch SET vote=p_ok
      WHERE dtxid=p_xid AND gid=p_gid AND (vote IS NULL OR vote=p_ok);
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown branch or conflicting vote'; END IF;
    PERFORM partdist.dtx_coord_notify(p_xid);
    RETURN true;
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_votes(p_xid bigint)
RETURNS text LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $$
    SELECT partdist.dtx_votes_latest(p_xid)
$$;

-- The only normal-path prepare driver. The router forwards one client COMMIT
-- here; it neither passes a participant list nor collects the prepare votes.
CREATE OR REPLACE FUNCTION partdist.dtx_record_commit(p_coord bigint,p_xid bigint,
    p_shards bigint[],p_cts bigint) RETURNS bigint
LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE v integer; result bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(p_xid);
    IF p_cts <= 0 THEN RAISE EXCEPTION 'invalid commit timestamp'; END IF;
    IF NOT EXISTS(SELECT FROM partdist.dtx_commit_decided
                  WHERE dtxid=p_xid AND coord_gsid=p_coord AND participants=p_shards) THEN
        RAISE EXCEPTION 'COMMIT decision must precede its timestamp';
    END IF;
    v:=partdist.dtx_decide(p_coord,p_xid,1,p_shards,p_cts);
    IF v IS DISTINCT FROM 1 THEN RAISE EXCEPTION 'coordinator rejected commit'; END IF;
    SELECT commit_ts INTO STRICT result FROM partdist.dtx_decision WHERE dtxid=p_xid;
    RETURN result;
END $$;

-- Also used after a crash between durable COMMIT and timestamp attachment.
-- No failure here can change the already chosen COMMIT into ABORT.
CREATE OR REPLACE FUNCTION partdist.dtx_complete_commit(p_xid bigint)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE d partdist.dtx_commit_decided; cts bigint;
BEGIN
    SELECT commit_ts INTO cts FROM partdist.dtx_decision WHERE dtxid=p_xid AND verdict=1;
    IF FOUND THEN RETURN cts; END IF;
    SELECT * INTO STRICT d FROM partdist.dtx_commit_decided WHERE dtxid=p_xid;
    IF NOT EXISTS(SELECT FROM partdist.pg_raft_group_status()
                  WHERE group_id=d.coord_gsid AND state='leader') THEN
        RAISE EXCEPTION 'coordinator lost leadership before timestamp attachment';
    END IF;
    cts:=partdist.dtx_commit_ts();
    RETURN partdist.dtx_self(format(
        'SELECT partdist.dtx_record_commit(%s,%s,%L::bigint[],%s)',
        d.coord_gsid,p_xid,d.participants,cts))::bigint;
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_coordinate(p_xid bigint)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE sh_plan text; plan jsonb; coord bigint; shards bigint[]; votes text; cts bigint;
        started timestamptz:=clock_timestamp(); timeout_ms integer;
        poll_s double precision:=0.004;
BEGIN
    -- A retry must return the same timestamp, never allocate a second one.
    SELECT commit_ts INTO cts FROM partdist.dtx_decision WHERE dtxid=p_xid AND verdict=1;
    IF FOUND THEN RETURN cts; END IF;
    IF EXISTS(SELECT FROM partdist.dtx_commit_decided WHERE dtxid=p_xid) THEN
        RETURN partdist.dtx_complete_commit(p_xid);
    END IF;
    sh_plan := partdist.dtx_coord_shmem_seal(p_xid);
    IF sh_plan IS NOT NULL THEN
        plan := sh_plan::jsonb;
    ELSE
        plan := partdist.dtx_self(format('SELECT partdist.dtx_seal(%s)',p_xid))::jsonb;
    END IF;
    coord:=(plan->>'coord')::bigint;
    SELECT array_agg(x::bigint) INTO shards FROM jsonb_array_elements_text(plan->'shards') x;
    IF current_setting('shardpg.prepare_timeout_ms', true) IS NULL OR
       current_setting('shardpg.prepare_timeout_ms', true) = '30s' THEN
        timeout_ms := 30000;
    ELSE
        SELECT coalesce((SELECT setting::integer FROM pg_settings
                         WHERE name='shardpg.prepare_timeout_ms'),30000) INTO timeout_ms;
    END IF;
    votes := partdist.dtx_wait_votes(p_xid, timeout_ms);
    IF votes <> 'READY' THEN
        PERFORM partdist.dtx_self(format('SELECT partdist.dtx_decide(%s,%s,2,%L::bigint[],0)',
                                        coord,p_xid,shards));
        RAISE EXCEPTION 'participant prepare failed or timed out';
    END IF;
    poll_s := 0.01;
    LOOP
        BEGIN
            IF NOT EXISTS(SELECT FROM partdist.dtx_commit_decided WHERE dtxid=p_xid) THEN
                IF partdist.dtx_self(format('SELECT partdist.dtx_enter_and_choose_commit(%s,%s,%L::bigint[])',
                                            coord,p_xid,shards))::integer IS DISTINCT FROM 1 THEN
                    RAISE EXCEPTION 'coordinator rejected COMMIT decision' USING ERRCODE='40001';
                END IF;
            END IF;
            -- Autonomous request above committed kind 6 to a quorum BEFORE asking TSO.
            RETURN partdist.dtx_complete_commit(p_xid);
        EXCEPTION
            WHEN SQLSTATE '40001' THEN RAISE;
            WHEN OTHERS THEN
                SELECT commit_ts INTO cts FROM partdist.dtx_decision WHERE dtxid=p_xid AND verdict=1;
                IF FOUND THEN RETURN cts; END IF;
                IF clock_timestamp()-started > timeout_ms*interval '1 millisecond' THEN
                    RAISE EXCEPTION 'DTX commit outcome is in doubt after prepare'
                        USING ERRCODE='08007';
                END IF;
                PERFORM pg_sleep(poll_s);
                IF poll_s < 0.05 THEN poll_s := least(poll_s * 1.5, 0.05); END IF;
        END;
    END LOOP;
END $$;

-- PREPARE registration must include the coordinator before the native prepare
-- WAL is durable, including the window before its vote is delivered.
CREATE OR REPLACE FUNCTION partdist.dtx_note_participant(p_dtxid bigint,p_gid text,p_gsids bigint[])
RETURNS boolean LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $$
    INSERT INTO partdist.dtx_participant(dtxid,gid,gsids,coord_gsid)
    VALUES(p_dtxid,p_gid,p_gsids,
           CASE WHEN left(p_gid,11)='shardpg_fc_' THEN split_part(p_gid,'_',4)::bigint END)
    ON CONFLICT(dtxid,gid) DO UPDATE SET gsids=EXCLUDED.gsids,
      coord_gsid=coalesce(EXCLUDED.coord_gsid,partdist.dtx_participant.coord_gsid),noted_at=now()
    RETURNING true
$$;

CREATE OR REPLACE FUNCTION partdist.dtx_finish_decision(p_xid bigint,p_coord bigint,
    p_verdict integer,p_cts bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE b record;
BEGIN
    IF p_verdict NOT IN (1,2) OR (p_verdict=1 AND p_cts<=0) THEN
        RAISE EXCEPTION 'invalid terminal decision';
    END IF;
    IF EXISTS(SELECT FROM partdist.dtx_participant WHERE dtxid=p_xid
              AND coord_gsid IS DISTINCT FROM p_coord) THEN
        RAISE EXCEPTION 'decision came from a different coordinator';
    END IF;
    PERFORM partdist.dtx_apply_decision(p_xid,p_verdict,p_cts);
    -- Verdict replication can write local raft_log rows. Let this SQL
    -- transaction commit before a fresh request opens COMMIT PREPARED
    -- through another connection; otherwise it can wait on its caller.
    IF pg_current_xact_id_if_assigned() IS NOT NULL THEN RETURN false; END IF;
    IF partdist.dtx_pending_exists(p_xid) THEN RETURN false; END IF;
    FOR b IN SELECT p.gid FROM partdist.dtx_participant p
             JOIN pg_prepared_xacts x USING(gid)
             WHERE p.dtxid=p_xid AND x.database=current_database()
    LOOP
        BEGIN
            PERFORM partdist.dtx_self(format('%s PREPARED %L',
                        CASE WHEN p_verdict=1 THEN 'COMMIT' ELSE 'ROLLBACK' END,b.gid));
        EXCEPTION WHEN OTHERS THEN
            -- Another recovery worker may already have finished it. An actual
            -- failure remains queued; never acknowledge on connection failure.
            IF EXISTS(SELECT FROM pg_prepared_xacts WHERE gid=b.gid) THEN RETURN false; END IF;
        END;
    END LOOP;
    DELETE FROM partdist.dtx_pair_receipt WHERE dtxid=p_xid;
    RETURN true;
END $$;

-- Run on coordinator leaders, outside the client request. The Raft-replicated
-- decision is the outbox: leadership changes need no router-local queue.
CREATE OR REPLACE FUNCTION partdist.dtx_dispatch()
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE d record; n record; delivered integer:=0; result text; complete boolean;
        cursor_id bigint; low_water bigint; min_open bigint;
        leader_groups bigint[]; follower_groups bigint[];
        rel_xids bigint[]:='{}'; rel_coords bigint[]:='{}';
        done_ids bigint[]:='{}'; v_last bigint;
        target_hosts text[]; target_ports integer[]; sh_targets text[]; par_rc integer;
BEGIN
    IF pg_current_xact_id_if_assigned() IS NOT NULL THEN RETURN 0; END IF;
    IF NOT pg_try_advisory_xact_lock(1936745540,1) THEN RETURN 0; END IF;
    FOR d IN (
        SELECT t.dtxid,t.coord_gsid,a.hostname,a.port,
               array_agg(DISTINCT g.gsid ORDER BY g.gsid) AS shards,
               false AS from_shmem
        FROM partdist.dtx_coord_tx t
        JOIN partdist.dtx_coord_branch b USING(dtxid)
        CROSS JOIN LATERAL unnest(b.gsids) AS g(gsid)
        JOIN partdist.partition_map m ON m.partition_id::bigint=t.coord_gsid
        JOIN partdist.node_map a ON a.node_id=m.primary_node
        GROUP BY t.dtxid,t.coord_gsid,a.hostname,a.port
        HAVING bool_and(b.vote IS FALSE)
        UNION ALL
        SELECT sa.dtxid, sa.coord_gsid, a.hostname, a.port, sa.shards, true AS from_shmem
        FROM partdist.dtx_coord_shmem_aborted() sa
        JOIN partdist.partition_map m ON m.partition_id::bigint=sa.coord_gsid
        JOIN partdist.node_map a ON a.node_id=m.primary_node
    ) ORDER BY dtxid LIMIT 32
    LOOP
        IF pg_current_xact_id_if_assigned() IS NOT NULL THEN RETURN greatest(delivered,1); END IF;
        BEGIN
            result:=partdist.dtx_rpc(d.hostname,d.port,
                format('SELECT partdist.dtx_decide(%s,%s,2,%L::bigint[],0)',
                       d.coord_gsid,d.dtxid,d.shards));
            IF result IS DISTINCT FROM '2' THEN CONTINUE; END IF;
            complete:=true;
            FOR n IN SELECT DISTINCT hostname,port FROM partdist.node_map
            LOOP
                BEGIN
                    result:=partdist.dtx_rpc(n.hostname,n.port,
                        format('SELECT partdist.dtx_finish_decision(%s,%s,2,0)',
                               d.dtxid,d.coord_gsid));
                    IF result IS DISTINCT FROM 't' THEN complete:=false; END IF;
                EXCEPTION WHEN OTHERS THEN complete:=false;
                END;
            END LOOP;
            IF complete THEN
                IF EXISTS(SELECT FROM partdist.dtx_ddl_shard WHERE group_id=d.coord_gsid) THEN
                    PERFORM partdist.dtx_rpc(d.hostname,d.port,format('SELECT partdist.dtx_refresh(%s)',d.coord_gsid));
                    PERFORM partdist.dtx_rpc(d.hostname,d.port,format('SELECT partdist.dtx_meta_event(%s,%s,5,NULL)',d.coord_gsid,d.dtxid));
                END IF;
                PERFORM partdist.dtx_tso_rpc(format(
                    'SELECT partdist.dtx_route_release(%s,%s)',
                    d.dtxid,d.coord_gsid));
                PERFORM partdist.dtx_coord_shmem_complete(ARRAY[d.dtxid]);
                IF NOT d.from_shmem THEN
                    DELETE FROM partdist.dtx_coord_branch WHERE dtxid=d.dtxid;
                    DELETE FROM partdist.dtx_coord_tx WHERE dtxid=d.dtxid;
                END IF;
            END IF;
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
    END LOOP;
    PERFORM partdist.dtx_resolve_first_attempts();
    IF pg_current_xact_id_if_assigned() IS NOT NULL THEN RETURN greatest(delivered,1); END IF;
    SELECT coalesce(array_agg(g.group_id) FILTER (WHERE g.state='leader' AND g.group_id>0), '{}'::bigint[]),
           coalesce(array_agg(g.group_id) FILTER (WHERE g.state='follower' AND g.group_id>0), '{}'::bigint[])
      INTO leader_groups, follower_groups
      FROM partdist.pg_raft_group_status() g;

    FOR d IN SELECT u.group_id
             FROM unnest(leader_groups) AS u(group_id)
             LEFT JOIN partdist.dtx_decision_replay r ON r.coord_gsid=u.group_id
             WHERE partdist.pg_raft_group_committed_plsn(u.group_id) > coalesce(r.plsn, 0)
               AND partdist.dtx_ctrl_needs_reindex(
                     partdist.local_partition_for_shard(u.group_id),
                     partdist.pg_raft_group_committed_plsn(u.group_id))
    LOOP
        IF pg_current_xact_id_if_assigned() IS NOT NULL THEN RETURN greatest(delivered,1); END IF;
        BEGIN
            PERFORM partdist.dtx_self(format('SELECT partdist.dtx_try_refresh(%s)',d.group_id));
        EXCEPTION WHEN OTHERS THEN NULL;
        END;
    END LOOP;
    SELECT last_id INTO cursor_id FROM partdist.dtx_dispatch_cursor WHERE singleton;
    SELECT least(min(dtxid), partdist.dtx_coord_shmem_min_open()) INTO min_open FROM partdist.dtx_coord_tx;
    low_water := least(cursor_id, coalesce(min_open - 1, cursor_id));
    FOR d IN SELECT dd.dtxid FROM partdist.dtx_commit_decided dd
             WHERE dd.dtxid > low_water
               AND dd.coord_gsid = ANY(leader_groups)
               AND NOT EXISTS
                 (SELECT FROM partdist.dtx_decision f WHERE f.dtxid=dd.dtxid)
             ORDER BY dd.dtxid LIMIT 32
    LOOP
        IF pg_current_xact_id_if_assigned() IS NOT NULL THEN RETURN greatest(delivered,1); END IF;
        BEGIN
            PERFORM partdist.dtx_complete_commit(d.dtxid);
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
    END LOOP;
    FOR d IN SELECT dd.* FROM partdist.dtx_decision dd
             WHERE dd.dtxid > low_water
               AND (dd.coord_gsid = ANY(leader_groups)
                    OR (dd.coord_gsid = ANY(follower_groups)
                        AND NOT EXISTS(SELECT FROM partdist.dtx_ddl_shard s
                                       WHERE s.group_id=dd.coord_gsid)
                        AND (partdist.dtx_coord_shmem_targets(dd.dtxid) IS NOT NULL
                             OR EXISTS(SELECT FROM partdist.dtx_coord_tx t
                                       WHERE t.dtxid=dd.dtxid AND t.coord_gsid=dd.coord_gsid))))
               AND NOT EXISTS (SELECT FROM partdist.dtx_dispatch_done done WHERE done.dtxid=dd.dtxid)
             ORDER BY dd.dtxid LIMIT 32
    LOOP
        v_last:=d.dtxid;
        complete:=true;
        sh_targets := partdist.dtx_coord_shmem_targets(d.dtxid);
        IF sh_targets IS NOT NULL AND NOT EXISTS(SELECT FROM partdist.dtx_ddl_shard WHERE group_id = d.coord_gsid) THEN
            SELECT coalesce(array_agg(split_part(e, ':', 2) ORDER BY split_part(e, ':', 1)::integer, split_part(e, ':', 2)), '{}'::text[]),
                   coalesce(array_agg(split_part(e, ':', 1)::integer ORDER BY split_part(e, ':', 1)::integer, split_part(e, ':', 2)), '{}'::integer[])
              INTO STRICT target_hosts, target_ports
              FROM unnest(sh_targets) AS e;
        ELSE
            SELECT coalesce(array_agg(t.hostname ORDER BY t.port, t.hostname), '{}'::text[]),
                   coalesce(array_agg(t.port ORDER BY t.port, t.hostname), '{}'::integer[])
              INTO STRICT target_hosts, target_ports
              FROM (
                SELECT DISTINCT b.hostname, b.port
                FROM partdist.dtx_coord_branch b
                WHERE b.dtxid = d.dtxid
                  AND NOT EXISTS (SELECT FROM partdist.dtx_ddl_shard WHERE group_id = d.coord_gsid)
                UNION
                SELECT DISTINCT nm.hostname, nm.port
                FROM partdist.node_map nm
                WHERE EXISTS (SELECT FROM partdist.dtx_ddl_shard WHERE group_id = d.coord_gsid)
                   OR NOT EXISTS (SELECT FROM partdist.dtx_coord_branch b WHERE b.dtxid = d.dtxid)
              ) t;
        END IF;
        IF cardinality(target_hosts) > 0 THEN
            par_rc := partdist.dtx_rpc_parallel_bool(
                target_hosts, target_ports,
                format('SELECT partdist.dtx_finish_decision(%s,%s,%s,%s)',
                       d.dtxid, d.coord_gsid, d.verdict, d.commit_ts));
            IF par_rc >= 0 THEN
                delivered := delivered + par_rc;
            ELSE
                delivered := delivered + (-1 - par_rc);
                complete := false;
            END IF;
        END IF;
        IF complete THEN
            IF EXISTS(SELECT FROM partdist.dtx_ddl_shard WHERE group_id=d.coord_gsid) THEN
                PERFORM partdist.dtx_self(format('SELECT partdist.dtx_meta_event(%s,%s,5,NULL)',d.coord_gsid,d.dtxid));
            END IF;
            done_ids := done_ids || d.dtxid;
            rel_xids := rel_xids || d.dtxid;
            rel_coords := rel_coords || d.coord_gsid;
        END IF;
    END LOOP;
    IF cardinality(rel_xids) > 0 THEN
        PERFORM partdist.dtx_tso_rpc(format(
            'SELECT count(*) FROM unnest(%L::bigint[],%L::bigint[]) AS t(x,c) WHERE partdist.dtx_route_release(t.x,t.c)',
            rel_xids, rel_coords));
    END IF;
    IF cardinality(done_ids) = 0 AND delivered = 0 AND pg_current_xact_id_if_assigned() IS NULL THEN
        delivered := delivered + partdist.dtx_recover_preparing();
        IF pg_current_xact_id_if_assigned() IS NOT NULL THEN RETURN greatest(delivered,1); END IF;
    END IF;
    IF cardinality(done_ids) > 0 THEN
        PERFORM partdist.dtx_coord_shmem_complete(done_ids);
        IF EXISTS(SELECT 1 FROM partdist.dtx_coord_tx WHERE dtxid = ANY(done_ids)) THEN
            DELETE FROM partdist.dtx_coord_branch WHERE dtxid = ANY(done_ids);
            DELETE FROM partdist.dtx_coord_tx WHERE dtxid = ANY(done_ids);
        END IF;
        INSERT INTO partdist.dtx_dispatch_done(dtxid)
            SELECT unnest(done_ids) ON CONFLICT DO NOTHING;
    END IF;
    IF v_last IS NOT NULL THEN
        UPDATE partdist.dtx_dispatch_cursor SET last_id=v_last WHERE singleton;
    END IF;
    PERFORM partdist.dtx_coord_shmem_complete(ARRAY(
        SELECT DISTINCT st.dtxid FROM partdist.dtx_coord_shmem_stale(2000) st
        WHERE EXISTS (SELECT 1 FROM partdist.dtx_dispatch_done dd WHERE dd.dtxid = st.dtxid)
    ));
    DELETE FROM partdist.dtx_coord_branch cb
     WHERE EXISTS (SELECT 1 FROM partdist.dtx_dispatch_done dd WHERE dd.dtxid = cb.dtxid);
    DELETE FROM partdist.dtx_coord_tx ct
     WHERE EXISTS (SELECT 1 FROM partdist.dtx_dispatch_done dd WHERE dd.dtxid = ct.dtxid);
    DELETE FROM partdist.dtx_dispatch_done x
     WHERE x.dtxid IN (SELECT y.dtxid FROM partdist.dtx_dispatch_done y
                        WHERE NOT EXISTS (SELECT FROM partdist.dtx_decision dd WHERE dd.dtxid=y.dtxid)
                        LIMIT 2000);
    RETURN delivered;
END $$;

REVOKE ALL ON partdist.dtx_route,partdist.dtx_coord_tx,partdist.dtx_coord_branch,
    partdist.dtx_dispatch_cursor,partdist.dtx_dispatch_done,partdist.dtx_commit_decided,partdist.dtx_decision_replay FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.dtx_rpc(text,integer,text),partdist.dtx_tso_rpc(text),
    partdist.dtx_self(text),partdist.dtx_route_claim(bigint,bigint),
    partdist.dtx_enlist(bigint,bigint,text,text,integer,bigint[]),
    partdist.dtx_seal(bigint),partdist.dtx_vote(bigint,text,boolean),
    partdist.dtx_branch_command(bigint,text),partdist.dtx_votes(bigint),
    partdist.dtx_coordinate(bigint),partdist.dtx_dispatch(),
    partdist.dtx_record_commit(bigint,bigint,bigint[],bigint),
    partdist.dtx_complete_commit(bigint),
    partdist.dtx_reindex_committed(bigint,oid,bigint),
    partdist.dtx_finish_decision(bigint,bigint,integer,bigint) FROM PUBLIC;

-- BEGIN ddl_metadata.sql (keep in sync with standalone upgrade)
-- Persistent, decision-only shards for DDL. Business shard identity and MVCC
-- remain separate; Citus shard IDs are reserved from its global sequence.
CREATE TABLE IF NOT EXISTS partdist.dtx_ddl_shard (
    owner_node integer PRIMARY KEY CHECK(owner_node>0),
    group_id bigint UNIQUE NOT NULL CHECK(group_id>0),
    anchor_oid oid
);
CREATE TABLE IF NOT EXISTS partdist.dtx_ddl_outcome (
    dtxid bigint PRIMARY KEY, coord_gsid bigint NOT NULL,
    verdict integer NOT NULL CHECK(verdict IN (1,2)), commit_ts bigint NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON partdist.dtx_ddl_outcome FROM PUBLIC;
CREATE TABLE IF NOT EXISTS partdist.dtx_ddl_rejected (
 coord_gsid bigint NOT NULL,dtxid bigint NOT NULL,
 PRIMARY KEY(coord_gsid,dtxid)
);
REVOKE ALL ON partdist.dtx_ddl_rejected FROM PUBLIC;

REVOKE ALL ON partdist.dtx_ddl_shard FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.local_partition_for_shard(p_global_shard_id bigint)
RETURNS oid LANGUAGE sql STABLE AS $$
    SELECT local_oid FROM partdist.shard_identity WHERE global_shard_id=p_global_shard_id
    UNION ALL
    SELECT anchor_oid FROM partdist.dtx_ddl_shard
      WHERE group_id=p_global_shard_id AND anchor_oid IS NOT NULL
$$;
CREATE OR REPLACE FUNCTION partdist.global_id_for_partition(p_local_oid oid)
RETURNS bigint LANGUAGE sql STABLE AS $$
    SELECT global_shard_id FROM partdist.shard_identity WHERE local_oid=p_local_oid
    UNION ALL
    SELECT group_id FROM partdist.dtx_ddl_shard WHERE anchor_oid=p_local_oid
$$;

CREATE OR REPLACE FUNCTION partdist.dtx_branch_set_ddl() RETURNS void
AS '$libdir/pg_partdist', 'partdist_dtx_branch_set_ddl' LANGUAGE c VOLATILE;

CREATE OR REPLACE FUNCTION partdist.dtx_ddl_install(
    p_owner integer,p_group bigint,p_members integer[])
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,partdist
SET citus.enable_ddl_propagation=off AS $$
DECLARE old partdist.dtx_ddl_shard; anchor oid; name text;
BEGIN
    IF NOT current_setting('pg_raft.node_id')::integer=ANY(p_members) THEN
        RAISE EXCEPTION 'DDL shard replica must be a worker member';
    END IF;
    SELECT * INTO old FROM partdist.dtx_ddl_shard WHERE owner_node=p_owner;
    IF FOUND AND old.group_id<>p_group THEN RAISE EXCEPTION 'DDL shard identity changed'; END IF;
    name:=format('dtx_ddl_anchor_%s',p_owner);
    EXECUTE format('CREATE TABLE IF NOT EXISTS partdist.%I (reserved boolean)',name);
    anchor:=to_regclass(format('partdist.%I',name))::oid;
    INSERT INTO partdist.dtx_ddl_shard(owner_node,group_id,anchor_oid)
      VALUES(p_owner,p_group,anchor)
      ON CONFLICT(owner_node) DO UPDATE SET anchor_oid=EXCLUDED.anchor_oid;
    IF NOT EXISTS(SELECT FROM partdist.raft_group WHERE group_id=p_group) THEN
        PERFORM partdist.pg_raft_group_create(p_group,p_members);
    END IF;
    RETURN true;
END $$;

-- Allocation commits independently before any worker receives its identity.
-- Retrying a partial initialization therefore reuses the same global IDs.
CREATE OR REPLACE FUNCTION partdist.dtx_ddl_allocate(p_owner integer)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE gid bigint;
BEGIN
    INSERT INTO partdist.dtx_ddl_shard AS d(owner_node,group_id)
      VALUES(p_owner,nextval('pg_catalog.pg_dist_shardid_seq'))
      ON CONFLICT(owner_node) DO UPDATE SET group_id=d.group_id
      RETURNING group_id INTO gid;
    RETURN gid;
END $$;

-- Called through an independent router connection before opening DDL task
-- sockets. Never change first_shard_coordinator or reuse a business table.
CREATE OR REPLACE FUNCTION partdist.dtx_ddl_ensure()
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE workers integer[]; owner integer; gid bigint; n record; answer text;
        started timestamptz:=clock_timestamp(); ready boolean;
BEGIN
    IF current_setting('pg_raft.node_id')::integer <>
       current_setting('pg_raft.coordinator_node_id')::integer THEN
        RAISE EXCEPTION 'DDL metadata initialization must run on the router';
    END IF;
    PERFORM pg_advisory_xact_lock(1936745540,2);
    SELECT array_agg(node_id ORDER BY node_id) INTO workers FROM partdist.node_map
      WHERE status='active' AND node_id<>current_setting('pg_raft.coordinator_node_id')::integer;
    IF cardinality(workers)<1 OR workers IS NULL THEN RAISE EXCEPTION 'no DDL worker members'; END IF;
    FOREACH owner IN ARRAY workers LOOP
        SELECT group_id INTO gid FROM partdist.dtx_ddl_shard WHERE owner_node=owner;
        IF gid IS NULL THEN
            gid:=partdist.dtx_self(format('SELECT partdist.dtx_ddl_allocate(%s)',owner))::bigint;
        END IF;
        FOR n IN SELECT hostname,port FROM partdist.node_map WHERE node_id=ANY(workers) LOOP
            answer:=partdist.dtx_rpc(n.hostname,n.port,format(
                'SELECT partdist.dtx_ddl_install(%s,%s,%L::integer[])',owner,gid,workers));
            IF answer IS DISTINCT FROM 't' THEN RAISE EXCEPTION 'DDL shard installation failed'; END IF;
        END LOOP;
    END LOOP;
    FOREACH owner IN ARRAY workers LOOP
        SELECT group_id INTO gid FROM partdist.dtx_ddl_shard WHERE owner_node=owner;
        FOR n IN SELECT unnest(workers) AS node_id LOOP
            IF NOT n.node_id=ANY(partdist.group_raft_members(gid,workers)) THEN
                PERFORM partdist.group_change_member(gid,n.node_id,true,workers);
            END IF;
        END LOOP;
    END LOOP;
    LOOP
        SELECT bool_and(EXISTS(SELECT FROM partdist.partition_map m
                  WHERE m.partition_id::bigint=d.group_id AND m.primary_node=ANY(workers)
                    AND partdist.node_group_status(m.primary_node,d.group_id,'state')='leader'
                    AND m.primary_term>=partdist.node_group_status(m.primary_node,d.group_id,'current_term')::bigint))
          INTO ready FROM partdist.dtx_ddl_shard d WHERE d.owner_node=ANY(workers);
        -- Group 0 can acknowledge the leader's route on the router before
        -- a worker applies it. Do not open DDL branches until every member
        -- can resolve each metadata shard; the first branch may be remote.
        IF ready THEN
            FOR n IN SELECT hostname,port FROM partdist.node_map WHERE node_id=ANY(workers) LOOP
                answer:=partdist.dtx_rpc(n.hostname,n.port,format(
                    'SELECT count(*)=%s AND coalesce(bool_and(coalesce(m.primary_node>0 AND m.primary_term>0,false)),false) FROM partdist.dtx_ddl_shard d LEFT JOIN partdist.partition_map m ON m.partition_id::bigint=d.group_id WHERE d.owner_node=ANY(%L::integer[])',
                    cardinality(workers),workers));
                IF answer IS DISTINCT FROM 't' THEN ready:=false; END IF;
            END LOOP;
        END IF;
        IF ready THEN RETURN true; END IF;
        IF clock_timestamp()-started>interval '25 seconds' THEN
            RAISE EXCEPTION 'DDL metadata shard election or route publication timed out';
        END IF;
        PERFORM pg_sleep(0.1);
    END LOOP;
END $$;

ALTER TABLE partdist.dtx_coord_branch ADD COLUMN IF NOT EXISTS native_fullxid bigint;

CREATE OR REPLACE FUNCTION partdist.dtx_branch_probe(text,bigint) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_branch_probe' LANGUAGE c STRICT VOLATILE;

-- Control entries 7/8/9 are restricted to permanent metadata groups.
CREATE OR REPLACE FUNCTION partdist.dtx_meta_event(bigint,bigint,integer,bigint[])
RETURNS boolean AS '$libdir/pg_raft','pg_raft_dtx_metadata_event' LANGUAGE c VOLATILE;

CREATE OR REPLACE FUNCTION partdist.dtx_meta_validate(c bigint,x bigint,k integer,v bigint[])
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE t partdist.dtx_coord_tx; b partdist.dtx_coord_branch; branch_key text; a record; shards bigint[];
BEGIN
 IF NOT EXISTS(SELECT FROM partdist.dtx_ddl_shard WHERE group_id=c) THEN RAISE EXCEPTION 'not a DDL metadata group'; END IF;
 IF k=0 THEN
   SELECT * INTO b FROM partdist.dtx_coord_branch b0 WHERE b0.dtxid=x AND b0.gid=format('shardpg_fc_%s_%s_%s',x,c,v[1]);
   IF FOUND THEN
     IF coalesce(v[2],0)<>0 AND b.native_fullxid IS DISTINCT FROM v[2] THEN RAISE EXCEPTION 'DDL admission probe identity changed'; END IF;
     RETURN true;
   END IF;
   RETURN false;
 END IF;
 IF k=10 THEN RETURN NOT EXISTS(SELECT FROM partdist.dtx_ddl_rejected WHERE coord_gsid=c AND dtxid=x); END IF;
 IF k=5 THEN
   IF NOT EXISTS(SELECT FROM partdist.dtx_ddl_outcome WHERE dtxid=x AND coord_gsid=c) THEN
     RAISE EXCEPTION 'DDL completion has no durable outcome'; END IF;
   RETURN EXISTS(SELECT FROM partdist.dtx_coord_tx WHERE dtxid=x);
 END IF;
 SELECT * INTO t FROM partdist.dtx_coord_tx WHERE dtxid=x;
 IF FOUND AND t.coord_gsid<>c THEN RAISE EXCEPTION 'DDL coordinator identity changed'; END IF;
 IF k=7 THEN
   IF EXISTS(SELECT FROM partdist.dtx_ddl_rejected WHERE coord_gsid=c AND dtxid=x) OR EXISTS(SELECT FROM partdist.dtx_ddl_outcome WHERE dtxid=x) THEN
     RAISE EXCEPTION 'DDL admission was rejected or transaction already completed'; END IF;
   IF cardinality(v)<5 OR v[1]<=0 OR v[2]<0 OR v[3]<0 OR v[4]<1 OR cardinality(v)<>v[4]+4 THEN
     RAISE EXCEPTION 'invalid DDL admission payload'; END IF;
   IF t.dtxid IS NOT NULL AND t.phase<>'OPEN' THEN RAISE EXCEPTION 'DDL participant set is sealed'; END IF;
   SELECT hostname,port INTO STRICT a FROM partdist.node_map WHERE node_id=v[1];
   branch_key:=format('shardpg_fc_%s_%s_%s',x,c,v[2]);shards:=v[5:cardinality(v)];
   SELECT * INTO b FROM partdist.dtx_coord_branch b0 WHERE b0.dtxid=x AND b0.gid=branch_key;
   IF FOUND THEN
     IF b.hostname<>a.hostname OR b.port<>a.port OR NOT b.gsids<@shards OR
        (b.native_fullxid IS NOT NULL AND v[3]<>0 AND b.native_fullxid<>v[3]) THEN
       RAISE EXCEPTION 'DDL branch identity changed'; END IF;
     RETURN b.gsids<>shards OR (b.native_fullxid IS NULL AND v[3]<>0);
   END IF;
   RETURN true;
 ELSIF k=8 THEN
   IF cardinality(v)<>2 OR v[2] NOT IN (0,1) THEN RAISE EXCEPTION 'invalid DDL vote'; END IF;
   branch_key:=format('shardpg_fc_%s_%s_%s',x,c,v[1]);
   SELECT * INTO STRICT b FROM partdist.dtx_coord_branch b0 WHERE b0.dtxid=x AND b0.gid=branch_key;
   IF v[2]=1 AND t.phase<>'PREPARE' THEN RAISE EXCEPTION 'unexpected DDL prepare vote'; END IF;
   IF b.vote IS NOT NULL AND b.vote<>(v[2]=1) THEN RAISE EXCEPTION 'conflicting DDL vote'; END IF;
   RETURN b.vote IS NULL;
 ELSIF k=9 THEN
   IF t.dtxid IS NULL OR t.phase='ABORT' THEN RAISE EXCEPTION 'DDL transaction cannot seal'; END IF;
   SELECT array_agg(DISTINCT s ORDER BY s) INTO shards FROM partdist.dtx_coord_branch b0 CROSS JOIN LATERAL unnest(b0.gsids)s WHERE b0.dtxid=x;
   IF cardinality(shards)<1 OR NOT c=ANY(shards) THEN RAISE EXCEPTION 'DDL coordinator has no participant'; END IF;
   RETURN t.phase<>'PREPARE';
 END IF;
 RAISE EXCEPTION 'unknown DDL control event';
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_meta_apply(c bigint,x bigint,k integer,v bigint[])
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE a record; branch_key text;
BEGIN
 IF k=10 THEN
   INSERT INTO partdist.dtx_ddl_rejected(coord_gsid,dtxid) VALUES(c,x) ON CONFLICT DO NOTHING;
 ELSIF k=7 THEN
   SELECT hostname,port INTO STRICT a FROM partdist.node_map WHERE node_id=v[1];
   branch_key:=format('shardpg_fc_%s_%s_%s',x,c,v[2]);
   INSERT INTO partdist.dtx_coord_tx(dtxid,coord_gsid) VALUES(x,c) ON CONFLICT DO NOTHING;
   INSERT INTO partdist.dtx_coord_branch AS b(dtxid,gid,hostname,port,gsids,native_fullxid)
     VALUES(x,branch_key,a.hostname,a.port,v[5:cardinality(v)],nullif(v[3],0))
     ON CONFLICT(dtxid,gid) DO UPDATE SET gsids=EXCLUDED.gsids,native_fullxid=coalesce(b.native_fullxid,EXCLUDED.native_fullxid);
 ELSIF k=8 THEN
   branch_key:=format('shardpg_fc_%s_%s_%s',x,c,v[1]);
   UPDATE partdist.dtx_coord_branch b SET vote=(v[2]=1) WHERE b.dtxid=x AND b.gid=branch_key;
 ELSIF k=9 THEN
   UPDATE partdist.dtx_coord_tx SET phase='PREPARE' WHERE dtxid=x;
 END IF;
END $$;
REVOKE ALL ON FUNCTION partdist.dtx_meta_event(bigint,bigint,integer,bigint[]),
 partdist.dtx_meta_validate(bigint,bigint,integer,bigint[]),
 partdist.dtx_meta_apply(bigint,bigint,integer,bigint[]) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.dtx_enlist_native(
    p_xid bigint,p_coord bigint,p_gid text,p_host text,p_port integer,
    p_shards bigint[],p_native bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE origin integer;
BEGIN
    IF EXISTS(SELECT FROM partdist.dtx_ddl_shard WHERE group_id=p_coord) THEN
      SELECT node_id INTO STRICT origin FROM partdist.node_map WHERE hostname=p_host AND port=p_port;
      IF p_gid<>format('shardpg_fc_%s_%s_%s',p_xid,p_coord,split_part(p_gid,'_',5)) THEN
        RAISE EXCEPTION 'invalid DDL branch identifier'; END IF;
      PERFORM partdist.dtx_meta_event(p_coord,p_xid,7,
        ARRAY[origin::bigint,split_part(p_gid,'_',5)::bigint,coalesce(p_native,0),cardinality(p_shards)::bigint]||p_shards);
      RETURN true;
    END IF;
    IF EXISTS(SELECT FROM partdist.dtx_decision WHERE dtxid=p_xid)
       OR EXISTS(SELECT FROM partdist.dtx_commit_decided WHERE dtxid=p_xid)
       OR EXISTS(SELECT FROM partdist.dtx_dispatch_done WHERE dtxid=p_xid) THEN
      RAISE EXCEPTION 'transaction already decided' USING ERRCODE='40001';
    END IF;
    IF NOT EXISTS(SELECT FROM partdist.dtx_coord_tx WHERE dtxid=p_xid) THEN
      IF partdist.dtx_coord_shmem_enlist(p_xid,p_coord,p_gid,p_host,p_port,p_shards,p_native) THEN
        RETURN true;
      END IF;
      IF partdist.dtx_coord_shmem_targets(p_xid) IS NOT NULL THEN
        RAISE EXCEPTION 'coordinator shmem branch capacity exceeded' USING ERRCODE='40001';
      END IF;
    END IF;
    PERFORM partdist.dtx_enlist(p_xid,p_coord,p_gid,p_host,p_port,p_shards);
    UPDATE partdist.dtx_coord_branch SET native_fullxid=coalesce(native_fullxid,p_native)
      WHERE dtxid=p_xid AND gid=p_gid
        AND (native_fullxid IS NULL OR p_native IS NULL OR native_fullxid=p_native);
    IF NOT FOUND THEN RAISE EXCEPTION 'native branch identity changed'; END IF;
    RETURN true;
END $$;

-- Private first-branch intent. Only dtx_route is a published coordinator.
-- A rejected GXID fences delayed claimants of the same failed transaction.
CREATE TABLE IF NOT EXISTS partdist.dtx_business_first (
    gxid bigint PRIMARY KEY, candidate bigint NOT NULL, connection_id bigint NOT NULL,
    origin_host text NOT NULL, origin_port integer NOT NULL, shards bigint[] NOT NULL,
    admission_host text NOT NULL, admission_port integer NOT NULL,
    native_fullxid bigint NOT NULL, origin_system text NOT NULL, origin_db oid NOT NULL,
    rejected boolean NOT NULL DEFAULT false,
    next_probe timestamptz NOT NULL DEFAULT clock_timestamp() + interval '5 seconds'
);
CREATE INDEX IF NOT EXISTS dtx_business_first_probe ON partdist.dtx_business_first(next_probe,gxid)
    WHERE NOT rejected;
REVOKE ALL ON partdist.dtx_business_first FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.dtx_business_origin_id() RETURNS text
AS '$libdir/pg_partdist','partdist_dtx_business_origin_id' LANGUAGE c STABLE;

CREATE OR REPLACE FUNCTION partdist.dtx_business_origin_status(native bigint,sys text,db oid)
RETURNS text LANGUAGE sql STRICT VOLATILE SET search_path=pg_catalog,partdist AS $$
    SELECT CASE WHEN native>0 AND partdist.dtx_business_origin_id()=sys
                     AND (SELECT oid FROM pg_database WHERE datname=current_database())=db
                THEN pg_xact_status(native::text::xid8) END
$$;

-- The caller serializes first admission on the TSO. Commit the pin on an
-- independent synchronous connection before sending anything to the candidate.
CREATE OR REPLACE FUNCTION partdist.dtx_business_reserve(x bigint,c bigint,conn bigint,h text,p integer,
    s bigint[],native bigint,sys text,db oid,leader_host text,leader_port integer) RETURNS boolean
LANGUAGE sql STRICT VOLATILE SET search_path=pg_catalog,partdist AS $$
    INSERT INTO partdist.dtx_business_first(gxid,candidate,connection_id,origin_host,origin_port,
        shards,native_fullxid,origin_system,origin_db,admission_host,admission_port)
        VALUES(x,c,conn,h,p,s,native,sys,db,leader_host,leader_port);
    SELECT true
$$;

CREATE OR REPLACE FUNCTION partdist.dtx_business_admit_origin(x bigint,c bigint,conn bigint,h text,p integer,
    s bigint[],native bigint,sys text,db oid,leader_host text,leader_port integer) RETURNS boolean
LANGUAGE plpgsql STRICT SET search_path=pg_catalog,partdist AS $$
DECLARE gid text:=format('shardpg_fc_%s_%s_%s',x,c,conn);
BEGIN
    -- Only the original physical server can establish the outcome of this XID.
    -- A delayed RPC must never create new enrollment for a dead native branch.
    IF partdist.dtx_business_origin_status(native,sys,db) IS DISTINCT FROM 'in progress'
       OR partdist.dtx_branch_probe(gid,native) IS DISTINCT FROM 'ACTIVE' THEN
        RAISE EXCEPTION 'first business branch is no longer active at its origin';
    END IF;
    IF h=leader_host AND p=leader_port THEN
        RETURN partdist.dtx_enlist_native(x,c,gid,h,p,s,native);
    END IF;
    RETURN partdist.dtx_rpc(leader_host,leader_port,format(
        'SELECT partdist.dtx_enlist_native(%s,%s,%L,%L,%s,%L,%s)',x,c,gid,h,p,s,native))='t';
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_register_business(x bigint,c bigint,conn bigint,h text,p integer,
    s bigint[],native bigint,sys text,db oid,ready boolean) RETURNS bigint
LANGUAGE plpgsql STRICT SET search_path=pg_catalog,partdist AS $$
DECLARE coord bigint; sh_coord bigint; a partdist.dtx_business_first; target record; result text;
BEGIN
    IF x<=0 OR c<=0 OR conn<0 OR native<=0 OR c IS DISTINCT FROM s[1] OR cardinality(s)=0 THEN
        RAISE EXCEPTION 'invalid first business branch';
    END IF;
    sh_coord := partdist.dtx_route_shmem_lookup(x);
    IF sh_coord < 0 THEN
        RAISE EXCEPTION 'first business branch was aborted';
    END IF;
    IF sh_coord > 0 THEN
        coord := sh_coord;
    ELSE
        SELECT coord_gsid INTO coord FROM partdist.dtx_route WHERE gxid=x;
    END IF;
    IF coord IS NULL THEN
        PERFORM pg_advisory_xact_lock(x);
        sh_coord := partdist.dtx_route_shmem_lookup(x);
        IF sh_coord < 0 THEN
            RAISE EXCEPTION 'first business branch was aborted';
        END IF;
        IF sh_coord > 0 THEN
            coord := sh_coord;
        ELSE
            SELECT coord_gsid INTO coord FROM partdist.dtx_route WHERE gxid=x;
        END IF;
    END IF;
    IF coord IS NULL THEN
        SELECT * INTO a FROM partdist.dtx_business_first WHERE gxid=x;
        IF NOT FOUND THEN
            IF EXISTS(SELECT FROM partdist.dtx_ddl_first_attempt WHERE gxid=x) THEN
                RAISE EXCEPTION 'transaction already has a DDL first registration';
            END IF;
            SELECT n.hostname,n.port INTO STRICT target FROM partdist.partition_map m
                JOIN partdist.node_map n ON n.node_id=m.primary_node WHERE m.partition_id=c::oid;
            IF h=target.hostname AND p=target.port THEN
                IF NOT ready THEN RAISE EXCEPTION 'first business shard is not ready for registration'; END IF;
            ELSE
                result:=partdist.dtx_rpc(target.hostname,target.port,format(
                    'SELECT EXISTS(SELECT FROM partdist.pg_raft_group_status() WHERE group_id=%s AND state=''leader'')',c));
                IF result IS DISTINCT FROM 't' THEN RAISE EXCEPTION 'first business shard is not ready for registration'; END IF;
            END IF;
            result:=partdist.dtx_rpc(h,p,format(
                'SELECT partdist.dtx_business_admit_origin(%s,%s,%s,%L,%s,%L,%s,%L,%s,%L,%s)',
                x,c,conn,h,p,s,native,sys,db,target.hostname,target.port));
            IF result IS DISTINCT FROM 't' THEN RAISE EXCEPTION 'first business admission failed'; END IF;
            sh_coord := partdist.dtx_route_shmem_publish(x, c);
            IF sh_coord < 0 THEN
                RAISE EXCEPTION 'first business branch was aborted';
            ELSIF sh_coord > 0 THEN
                coord := sh_coord;
                IF coord = c THEN RETURN coord; END IF;
            ELSE
                INSERT INTO partdist.dtx_route(gxid,coord_gsid) VALUES(x,c);
                RETURN c;
            END IF;
        ELSE
            IF a.rejected THEN RAISE EXCEPTION 'first business branch was aborted'; END IF;
            coord:=a.candidate;
            result:=partdist.dtx_rpc(a.origin_host,a.origin_port,format(
                'SELECT partdist.dtx_business_admit_origin(%s,%s,%s,%L,%s,%L,%s,%L,%s,%L,%s)',
                x,coord,a.connection_id,a.origin_host,a.origin_port,a.shards,a.native_fullxid,a.origin_system,a.origin_db,
                a.admission_host,a.admission_port));
            IF result IS DISTINCT FROM 't' THEN RAISE EXCEPTION 'first business admission failed'; END IF;
            INSERT INTO partdist.dtx_route(gxid,coord_gsid) VALUES(x,coord);
            DELETE FROM partdist.dtx_business_first WHERE gxid=x;
            IF a.connection_id=conn AND a.origin_host=h AND a.origin_port=p AND a.native_fullxid=native
               AND a.origin_system=sys AND a.origin_db=db AND a.shards=s THEN RETURN coord; END IF;
        END IF;
    END IF;
    SELECT n.hostname,n.port INTO STRICT target FROM partdist.partition_map m
        JOIN partdist.node_map n ON n.node_id=m.primary_node WHERE m.partition_id=coord::oid;
    result:=partdist.dtx_rpc(target.hostname,target.port,format(
        'SELECT partdist.dtx_enlist_native(%s,%s,%L,%L,%s,%L,%s)',
        x,coord,format('shardpg_fc_%s_%s_%s',x,coord,conn),h,p,s,native));
    IF result IS DISTINCT FROM 't' THEN RAISE EXCEPTION 'business branch admission failed'; END IF;
    RETURN coord;
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_recover_business_first() RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE id bigint; a partdist.dtx_business_first; status text; closed integer:=0;
BEGIN
    IF current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN RETURN 0; END IF;
    FOR id IN SELECT gxid FROM partdist.dtx_business_first WHERE NOT rejected AND next_probe<=clock_timestamp()
              ORDER BY next_probe,gxid LIMIT 16 LOOP
        IF NOT pg_try_advisory_xact_lock(id) THEN CONTINUE; END IF;
        SELECT * INTO a FROM partdist.dtx_business_first WHERE gxid=id AND NOT rejected;
        IF NOT FOUND THEN CONTINUE; END IF;
        UPDATE partdist.dtx_business_first SET next_probe=clock_timestamp()+interval '5 seconds' WHERE gxid=id;
        BEGIN
            status:=partdist.dtx_rpc(a.origin_host,a.origin_port,format(
                'SELECT coalesce(partdist.dtx_business_origin_status(%s,%L,%s),''unknown'')',
                a.native_fullxid,a.origin_system,a.origin_db));
            IF status='aborted' THEN
                UPDATE partdist.dtx_business_first SET rejected=true WHERE gxid=id;
                closed:=closed+1;
            END IF;
        EXCEPTION WHEN OTHERS THEN NULL; -- unavailable origin: retain the original pin
        END;
    END LOOP;
    RETURN closed;
END $$;
REVOKE ALL ON FUNCTION partdist.dtx_business_origin_id(),partdist.dtx_business_origin_status(bigint,text,oid),
    partdist.dtx_business_reserve(bigint,bigint,bigint,text,integer,bigint[],bigint,text,oid,text,integer),
    partdist.dtx_business_admit_origin(bigint,bigint,bigint,text,integer,bigint[],bigint,text,oid,text,integer),
    partdist.dtx_register_business(bigint,bigint,bigint,text,integer,bigint[],bigint,text,oid,boolean),
    partdist.dtx_recover_business_first() FROM PUBLIC;

-- The intent is durable BEFORE contacting a candidate. A lost admission reply
-- pins the candidate until a quorum resolves admission or records rejection.
CREATE TABLE IF NOT EXISTS partdist.dtx_ddl_first_attempt (
 gxid bigint PRIMARY KEY,candidate bigint NOT NULL,connection_id bigint NOT NULL,
 origin_host text NOT NULL,origin_port integer NOT NULL,shards bigint[] NOT NULL,
 native_fullxid bigint,state text NOT NULL CHECK(state IN ('PENDING','ACTIVE','REJECTED','DONE')),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON partdist.dtx_ddl_first_attempt FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.dtx_first_reserve(x bigint,c bigint,conn bigint,h text,p integer,s bigint[],native bigint)
RETURNS jsonb LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE a partdist.dtx_ddl_first_attempt;
BEGIN
 INSERT INTO partdist.dtx_ddl_first_attempt AS old(gxid,candidate,connection_id,origin_host,origin_port,shards,native_fullxid,state)
 VALUES(x,c,conn,h,p,s,native,'PENDING')
 ON CONFLICT(gxid) DO UPDATE SET
 candidate=CASE WHEN old.state='REJECTED' THEN EXCLUDED.candidate ELSE old.candidate END,
 connection_id=CASE WHEN old.state='REJECTED' THEN EXCLUDED.connection_id ELSE old.connection_id END,
 origin_host=CASE WHEN old.state='REJECTED' THEN EXCLUDED.origin_host ELSE old.origin_host END,
 origin_port=CASE WHEN old.state='REJECTED' THEN EXCLUDED.origin_port ELSE old.origin_port END,
 shards=CASE WHEN old.state='REJECTED' THEN EXCLUDED.shards ELSE old.shards END,
 native_fullxid=CASE WHEN old.state='REJECTED' THEN EXCLUDED.native_fullxid ELSE old.native_fullxid END,
 state=CASE WHEN old.state='REJECTED' THEN 'PENDING' ELSE old.state END,updated_at=clock_timestamp()
 RETURNING * INTO a;
 RETURN to_jsonb(a);
END $$;
CREATE OR REPLACE FUNCTION partdist.dtx_first_publish(x bigint,c bigint)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE chosen bigint;
BEGIN
 IF NOT EXISTS(SELECT FROM partdist.dtx_ddl_first_attempt WHERE gxid=x AND candidate=c AND state IN ('PENDING','ACTIVE')) THEN
   RAISE EXCEPTION 'DDL first registration intent is not publishable'; END IF;
 INSERT INTO partdist.dtx_route AS r(gxid,coord_gsid) VALUES(x,c)
 ON CONFLICT(gxid) DO UPDATE SET coord_gsid=r.coord_gsid RETURNING coord_gsid INTO chosen;
 IF chosen<>c THEN RAISE EXCEPTION 'DDL first coordinator changed'; END IF;
 UPDATE partdist.dtx_ddl_first_attempt SET state='ACTIVE',updated_at=clock_timestamp() WHERE gxid=x;
 RETURN chosen;
END $$;
CREATE OR REPLACE FUNCTION partdist.dtx_first_reject(x bigint,c bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
BEGIN
 UPDATE partdist.dtx_ddl_first_attempt SET state='REJECTED',updated_at=clock_timestamp()
 WHERE gxid=x AND candidate=c AND state='PENDING';
 RETURN true;
END $$;
CREATE OR REPLACE FUNCTION partdist.dtx_route_release(x bigint,c bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
BEGIN
 IF NOT pg_try_advisory_xact_lock(x) THEN
   RAISE EXCEPTION 'business route registration in progress' USING ERRCODE='55P03';
 END IF;
 PERFORM partdist.dtx_route_shmem_release(x, c, false);
 IF EXISTS(SELECT 1 FROM partdist.dtx_business_first WHERE gxid=x AND candidate=c AND NOT rejected) THEN
   UPDATE partdist.dtx_business_first SET rejected=true WHERE gxid=x AND candidate=c AND NOT rejected;
 END IF;
 IF EXISTS(SELECT 1 FROM partdist.dtx_route WHERE gxid=x AND coord_gsid=c) THEN
   DELETE FROM partdist.dtx_route WHERE gxid=x AND coord_gsid=c;
 END IF;
 IF EXISTS(SELECT 1 FROM partdist.dtx_ddl_first_attempt WHERE gxid=x AND candidate=c AND state='ACTIVE') THEN
   UPDATE partdist.dtx_ddl_first_attempt SET state='DONE',updated_at=clock_timestamp()
   WHERE gxid=x AND candidate=c AND state='ACTIVE';
 END IF;
 RETURN true;
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_register_first_native(
 p_xid bigint,p_candidate bigint,p_connection bigint,p_host text,p_port integer,p_shards bigint[],p_native bigint)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE coord bigint;n record;gid text;answer text;a jsonb;old_error text;
BEGIN
 IF p_xid<=0 OR p_candidate<=0 OR p_connection<0 OR cardinality(p_shards)<1 OR NOT p_candidate=ANY(p_shards) THEN
   RAISE EXCEPTION 'invalid first registration'; END IF;
 PERFORM pg_advisory_xact_lock(p_xid);
 SELECT coord_gsid INTO coord FROM partdist.dtx_route WHERE gxid=p_xid;
 IF coord IS NULL THEN
   IF EXISTS(SELECT FROM partdist.dtx_business_first WHERE gxid=p_xid) THEN
     RAISE EXCEPTION 'transaction already has a business first registration';
   END IF;
   a:=partdist.dtx_self(format('SELECT partdist.dtx_first_reserve(%s,%s,%s,%L,%s,%L::bigint[],%s)',
     p_xid,p_candidate,p_connection,p_host,p_port,p_shards,coalesce(p_native::text,'NULL')))::jsonb;
   IF a->>'state'='DONE' THEN RAISE EXCEPTION 'DDL transaction registration already completed'; END IF;
   coord:=(a->>'candidate')::bigint;
   SELECT m.hostname,m.port INTO STRICT n FROM partdist.partition_map pm JOIN partdist.node_map m ON m.node_id=pm.primary_node WHERE pm.partition_id::bigint=coord;
   gid:=format('shardpg_fc_%s_%s_%s',p_xid,coord,a->>'connection_id');
   BEGIN
     answer:=partdist.dtx_rpc(n.hostname,n.port,format('SELECT partdist.dtx_enlist_native(%s,%s,%L,%L,%s,%L::bigint[],%s)',
       p_xid,coord,gid,a->>'origin_host',a->>'origin_port',ARRAY(SELECT jsonb_array_elements_text(a->'shards')::bigint),coalesce(a->>'native_fullxid','NULL')));
     IF answer IS DISTINCT FROM 't' THEN RAISE EXCEPTION 'participant admission failed'; END IF;
   EXCEPTION WHEN OTHERS THEN
     GET STACKED DIAGNOSTICS old_error=MESSAGE_TEXT;
     BEGIN
       answer:=partdist.dtx_rpc(n.hostname,n.port,format('SELECT partdist.dtx_meta_event(%s,%s,0,ARRAY[%s,%s]::bigint[])',
         coord,p_xid,a->>'connection_id',coalesce(a->>'native_fullxid','0')));
     EXCEPTION WHEN OTHERS THEN
       RAISE EXCEPTION 'DDL admission outcome is unknown; candidate remains pinned: %',old_error;
     END;
     IF answer IS DISTINCT FROM 't' THEN
       PERFORM partdist.dtx_self(format('SELECT partdist.dtx_first_reject(%s,%s)',p_xid,coord));
       RAISE EXCEPTION 'DDL candidate rejected its first registration: %',old_error;
     END IF;
   END;
   coord:=partdist.dtx_self(format('SELECT partdist.dtx_first_publish(%s,%s)',p_xid,coord))::bigint;
 END IF;
 SELECT m.hostname,m.port INTO STRICT n FROM partdist.partition_map pm JOIN partdist.node_map m ON m.node_id=pm.primary_node WHERE pm.partition_id::bigint=coord;
 gid:=format('shardpg_fc_%s_%s_%s',p_xid,coord,p_connection);
 answer:=partdist.dtx_rpc(n.hostname,n.port,format('SELECT partdist.dtx_enlist_native(%s,%s,%L,%L,%s,%L::bigint[],%s)',
   p_xid,coord,gid,p_host,p_port,p_shards,coalesce(p_native::text,'NULL')));
 IF answer IS DISTINCT FROM 't' THEN RAISE EXCEPTION 'participant admission failed'; END IF;
 RETURN coord;
END $$;

-- Only the TSO/router resolves abandoned first-attempt intents. A quorum
-- rejection fence is required before trying a different candidate.
CREATE OR REPLACE FUNCTION partdist.dtx_resolve_first_attempts()
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE a partdist.dtx_ddl_first_attempt;n record;answer text;status text;count integer:=0;
BEGIN
 IF current_setting('pg_raft.node_id')::integer<>current_setting('pg_raft.coordinator_node_id')::integer THEN RETURN 0; END IF;
 count:=partdist.dtx_recover_business_first();
 FOR a IN SELECT * FROM partdist.dtx_ddl_first_attempt WHERE state IN ('PENDING','ACTIVE')
   AND updated_at<clock_timestamp()-interval '5 seconds' ORDER BY updated_at LIMIT 16 LOOP
  IF NOT pg_try_advisory_xact_lock(a.gxid) THEN CONTINUE; END IF;
  BEGIN
   SELECT m.hostname,m.port INTO STRICT n FROM partdist.partition_map pm JOIN partdist.node_map m ON m.node_id=pm.primary_node WHERE pm.partition_id::bigint=a.candidate;
   IF a.state='PENDING' THEN
    answer:=partdist.dtx_rpc(n.hostname,n.port,format('SELECT partdist.dtx_meta_event(%s,%s,0,ARRAY[%s,%s]::bigint[])',a.candidate,a.gxid,a.connection_id,coalesce(a.native_fullxid,0)));
    IF answer='t' THEN
      PERFORM partdist.dtx_self(format('SELECT partdist.dtx_first_publish(%s,%s)',a.gxid,a.candidate));
    ELSIF answer='f' THEN
      PERFORM partdist.dtx_self(format('SELECT partdist.dtx_first_reject(%s,%s)',a.gxid,a.candidate));
      CONTINUE;
    ELSE CONTINUE;
    END IF;
   END IF;
   IF a.native_fullxid IS NOT NULL THEN
    answer:=format('shardpg_fc_%s_%s_%s',a.gxid,a.candidate,a.connection_id);
    status:=partdist.dtx_rpc(a.origin_host,a.origin_port,format('SELECT partdist.dtx_branch_probe(%L,%s)',answer,a.native_fullxid));
    IF status='ABORTED' THEN
      PERFORM partdist.dtx_rpc(n.hostname,n.port,format('SELECT partdist.dtx_vote(%s,%L,false)',a.gxid,answer));
    END IF;
   END IF;
   count:=count+1;
  EXCEPTION WHEN OTHERS THEN NULL;
  END;
 END LOOP;
 RETURN count;
END $$;
REVOKE ALL ON FUNCTION partdist.dtx_first_reserve(bigint,bigint,bigint,text,integer,bigint[],bigint),
 partdist.dtx_first_publish(bigint,bigint),partdist.dtx_first_reject(bigint,bigint),
 partdist.dtx_route_release(bigint,bigint),partdist.dtx_resolve_first_attempts() FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.dtx_register_first(
    p_xid bigint,p_candidate bigint,p_connection bigint,
    p_host text,p_port integer,p_shards bigint[])
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
BEGIN
    RETURN partdist.dtx_register_first_native(p_xid,p_candidate,p_connection,p_host,p_port,p_shards,NULL);
END $$;

-- Recover missing votes after an original router or task backend exits.
-- Native PREPARE is the durable vote witness; active or unprovable xids are
-- retained. A native abort permits ABORT, never an override of durable COMMIT.
CREATE OR REPLACE FUNCTION partdist.dtx_recover_preparing()
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE d record; b record; answer text; votes text; shards bigint[];
        timeout_ms integer; count integer:=0; has_sql_stale boolean; has_sh_stale boolean;
BEGIN
    has_sql_stale := EXISTS (SELECT 1 FROM partdist.dtx_coord_tx
                             WHERE phase IN ('OPEN','PREPARE','COMMITTING')
                               AND created_at < clock_timestamp() - interval '2 seconds');
    has_sh_stale := EXISTS (SELECT 1 FROM partdist.dtx_coord_shmem_stale(2000));
    IF NOT has_sql_stale AND NOT has_sh_stale THEN
        RETURN 0;
    END IF;
    IF current_setting('shardpg.prepare_timeout_ms', true) IS NULL OR
       current_setting('shardpg.prepare_timeout_ms', true) = '30s' THEN
        timeout_ms := 30000;
    ELSE
        SELECT coalesce((SELECT setting::integer FROM pg_settings
                         WHERE name='shardpg.prepare_timeout_ms'),30000) INTO timeout_ms;
    END IF;
    FOR d IN (
      SELECT t.dtxid,t.coord_gsid,t.phase,t.created_at,false AS from_shmem,NULL::bigint[] AS sh_shards
      FROM partdist.dtx_coord_tx t
      JOIN partdist.pg_raft_group_status() g ON g.group_id=t.coord_gsid
      WHERE t.phase IN ('OPEN','PREPARE','COMMITTING') AND g.state='leader'
        AND t.created_at < clock_timestamp() - interval '2 seconds'
        AND (t.phase IN ('PREPARE','COMMITTING') OR EXISTS(SELECT FROM partdist.dtx_coord_branch cb
             WHERE cb.dtxid=t.dtxid AND cb.vote IS NULL AND cb.native_fullxid IS NOT NULL))
        AND NOT EXISTS(SELECT FROM partdist.dtx_decision x WHERE x.dtxid=t.dtxid)
        AND NOT EXISTS(SELECT FROM partdist.dtx_commit_decided x WHERE x.dtxid=t.dtxid)
        AND NOT EXISTS(SELECT FROM partdist.dtx_ddl_outcome x WHERE x.dtxid=t.dtxid)
      UNION ALL
      SELECT DISTINCT ON (st.dtxid) st.dtxid,st.coord_gsid,st.phase,st.created_at,true AS from_shmem,st.shards AS sh_shards
      FROM partdist.dtx_coord_shmem_stale(2000) st
      JOIN partdist.pg_raft_group_status() g ON g.group_id=st.coord_gsid AND g.state='leader'
      WHERE NOT EXISTS(SELECT FROM partdist.dtx_decision x WHERE x.dtxid=st.dtxid)
        AND NOT EXISTS(SELECT FROM partdist.dtx_commit_decided x WHERE x.dtxid=st.dtxid)
    ) ORDER BY dtxid LIMIT 32
    LOOP
      FOR b IN (
        SELECT cb.gid, cb.hostname, cb.port, cb.native_fullxid
        FROM partdist.dtx_coord_branch cb
        WHERE NOT d.from_shmem AND cb.dtxid=d.dtxid AND cb.vote IS NULL AND cb.native_fullxid IS NOT NULL
        UNION ALL
        SELECT st2.gid, st2.hostname, st2.port, st2.native_fullxid
        FROM partdist.dtx_coord_shmem_stale(2000) st2
        WHERE d.from_shmem AND st2.dtxid=d.dtxid AND st2.vote IS NULL AND st2.native_fullxid IS NOT NULL
      )
      LOOP
        BEGIN
          answer:=partdist.dtx_rpc(b.hostname,b.port,format(
            'SELECT partdist.dtx_branch_probe(%L,%s)',b.gid,b.native_fullxid));
          IF answer='ABORTED' OR (answer='PREPARED' AND d.phase IN ('PREPARE','COMMITTING')) THEN
            PERFORM partdist.dtx_self(format('SELECT partdist.dtx_vote(%s,%L,%s)',
              d.dtxid,b.gid,CASE WHEN answer='PREPARED' THEN 'true' ELSE 'false' END));
          END IF;
        EXCEPTION WHEN OTHERS THEN NULL;
        END;
      END LOOP;
      votes:=partdist.dtx_votes(d.dtxid);
      IF votes='ABORT' THEN
        BEGIN
          PERFORM partdist.dtx_self(format('SELECT partdist.dtx_coordinate(%s)',d.dtxid));
          count:=count+1;
        EXCEPTION WHEN OTHERS THEN count:=count+1;
        END;
      ELSIF d.phase='COMMITTING' AND votes='READY' THEN
        BEGIN
          PERFORM partdist.dtx_self(format('SELECT partdist.dtx_coordinate(%s)',d.dtxid));
          count:=count+1;
        EXCEPTION WHEN OTHERS THEN NULL;
        END;
      ELSIF d.phase IN ('OPEN','PREPARE') AND
            d.created_at < clock_timestamp() - (timeout_ms * interval '1 millisecond') THEN
        BEGIN
          IF d.from_shmem THEN
            shards := d.sh_shards;
          ELSE
            SELECT array_agg(DISTINCT s ORDER BY s) INTO shards
            FROM partdist.dtx_coord_branch cb CROSS JOIN LATERAL unnest(cb.gsids) s
            WHERE cb.dtxid=d.dtxid;
          END IF;
          IF coalesce(cardinality(shards),0) > 0 THEN
            PERFORM partdist.dtx_self(format('SELECT partdist.dtx_decide(%s,%s,2,%L::bigint[],0)',
                                            d.coord_gsid,d.dtxid,shards));
            count:=count+1;
          END IF;
        EXCEPTION WHEN OTHERS THEN NULL;
        END;
      END IF;
    END LOOP;
    RETURN count;
END $$;

-- Retained DDL receipts are rebuilt from quorum records and survive FORGET.
-- A router resuming after native PREPARE can obtain the same terminal answer
-- even when background recovery completed phase two before it reconnects.
CREATE OR REPLACE FUNCTION partdist.dtx_ddl_finish(p_coord bigint,p_xid bigint)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE v integer;
BEGIN
    -- Refresh takes replay-index row locks. Release them before coordinate
    -- opens another connection to seal, vote, or record a decision.
    PERFORM partdist.dtx_self(format('SELECT partdist.dtx_refresh(%s)',p_coord));
    SELECT verdict INTO v FROM partdist.dtx_ddl_outcome WHERE dtxid=p_xid AND coord_gsid=p_coord;
    IF v IS NOT NULL THEN RETURN v; END IF;
    BEGIN
      PERFORM partdist.dtx_coordinate(p_xid);
    EXCEPTION WHEN OTHERS THEN
      PERFORM partdist.dtx_self(format('SELECT partdist.dtx_refresh(%s)',p_coord));
      SELECT verdict INTO v FROM partdist.dtx_ddl_outcome WHERE dtxid=p_xid AND coord_gsid=p_coord;
      IF v IS NULL THEN RAISE; END IF;
      RETURN v;
    END;
    PERFORM partdist.dtx_self(format('SELECT partdist.dtx_refresh(%s)',p_coord));
    SELECT verdict INTO STRICT v FROM partdist.dtx_ddl_outcome WHERE dtxid=p_xid AND coord_gsid=p_coord;
    RETURN v;
END $$;

REVOKE ALL ON FUNCTION partdist.dtx_branch_set_ddl(),
 partdist.dtx_ddl_install(integer,bigint,integer[]),partdist.dtx_ddl_ensure(),
 partdist.dtx_ddl_allocate(integer),
 partdist.dtx_register_first(bigint,bigint,bigint,text,integer,bigint[]),
 partdist.dtx_register_first_native(bigint,bigint,bigint,text,integer,bigint[],bigint),
 partdist.dtx_enlist_native(bigint,bigint,text,text,integer,bigint[],bigint),
 partdist.dtx_branch_probe(text,bigint),partdist.dtx_recover_preparing(),
 partdist.dtx_ddl_finish(bigint,bigint) FROM PUBLIC;
