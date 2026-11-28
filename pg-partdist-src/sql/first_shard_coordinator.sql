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

-- SQL indexes and this cursor commit together. The shared Raft apply cursor
-- alone is insufficient: its advance survives a rollback of the SQL indexes.
-- Called under the coordinator's replication claim, with a committed bound.
-- Recovery-only reader: a missing position in the committed prefix is
-- corruption, not a non-DTX record and never evidence of no decision.
CREATE OR REPLACE FUNCTION partdist.partwal_read_dtx_record_required(
 p_partition_id oid,p_partition_lsn bigint,p_info integer,p_flags integer,p_data bytea,OUT kind integer,OUT dtxid bigint,
 OUT coord_gsid bigint,OUT commit_ts bigint,OUT verdict integer,OUT participants bigint[])
RETURNS record LANGUAGE c STRICT STABLE
AS '$libdir/pg_partdist','pg_partdist_partwal_read_dtx_record_required';
REVOKE ALL ON FUNCTION partdist.partwal_read_dtx_record_required(oid,bigint,integer,integer,bytea) FROM PUBLIC;

-- Rebuildable terminal history. FORGET retires delivery bookkeeping, not the
-- immutable outcome. Authority remains the committed RDL-bound ParWAL prefix;
-- this SQL projection and its replay cursor commit/roll back together.
CREATE TABLE IF NOT EXISTS partdist.dtx_outcome (
 dtxid bigint PRIMARY KEY CHECK(dtxid>0),
 coord_gsid bigint NOT NULL CHECK(coord_gsid>0),
 verdict smallint NOT NULL CHECK(verdict IN (1,2)),
 commit_ts bigint NOT NULL CHECK(commit_ts>=0),
 participants bigint[] NOT NULL,
 chosen_plsn bigint NOT NULL DEFAULT 0 CHECK(chosen_plsn>=0),
 decided_plsn bigint NOT NULL DEFAULT 0 CHECK(decided_plsn>=0),
 forgotten_plsn bigint NOT NULL DEFAULT 0 CHECK(forgotten_plsn>=0),
 CHECK(chosen_plsn>0 OR decided_plsn>0),
 CHECK(verdict=1 OR commit_ts=0),
 CHECK(verdict<>1 OR decided_plsn=0 OR commit_ts>0)
);
CREATE TABLE IF NOT EXISTS partdist.dtx_outcome_replay (
 coord_gsid bigint PRIMARY KEY,
 plsn bigint NOT NULL DEFAULT 0 CHECK(plsn>=0)
);
REVOKE ALL ON partdist.dtx_outcome,partdist.dtx_outcome_replay FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.dtx_reindex_outcomes(
 p_coord bigint,p_oid oid,p_upto bigint) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE from_plsn bigint; r record; old partdist.dtx_outcome;
BEGIN
 IF p_coord IS NULL OR p_oid IS NULL OR p_upto IS NULL OR p_upto<0
    OR NOT EXISTS(SELECT FROM partdist.shard_identity
                  WHERE global_shard_id=p_coord AND local_oid=p_oid)
    OR p_upto>partdist.pg_raft_group_committed_plsn(p_coord) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='outcome replay requires the exact local shard and committed ParWAL bound';
 END IF;
 -- The cursor and projected decisions commit atomically. Repeated inquiries
 -- at this exact bound need no row lock, including inside a longer DTX.
 IF EXISTS(SELECT FROM partdist.dtx_outcome_replay
            WHERE coord_gsid=p_coord AND plsn=p_upto) THEN RETURN; END IF;
 INSERT INTO partdist.dtx_outcome_replay(coord_gsid) VALUES(p_coord) ON CONFLICT DO NOTHING;
 SELECT plsn INTO STRICT from_plsn FROM partdist.dtx_outcome_replay
  WHERE coord_gsid=p_coord FOR UPDATE;
 IF from_plsn>p_upto THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='outcome replay cursor exceeds committed history';
 END IF;
 IF from_plsn=p_upto THEN RETURN; END IF;
 FOR r IN SELECT e.plsn,d.* FROM partdist.pg_raft_group_committed_data(p_coord,from_plsn,p_upto) e
          CROSS JOIN LATERAL partdist.partwal_read_dtx_record_required(
            p_oid,e.plsn,e.info,e.flags,decode(e.record_hex,'hex')) d
          WHERE d.kind IN (2,5,6) ORDER BY e.plsn LOOP
  IF r.coord_gsid IS DISTINCT FROM p_coord OR r.dtxid<=0 THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='outcome record belongs to a different coordinator';
  END IF;
  SELECT * INTO old FROM partdist.dtx_outcome WHERE dtxid=r.dtxid FOR UPDATE;
  IF FOUND AND old.coord_gsid<>p_coord THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='transaction outcome changes its coordinator';
  END IF;
  IF r.kind=6 THEN
   IF r.verdict<>1 OR r.commit_ts<>0 OR cardinality(r.participants)=0
      OR (old.dtxid IS NOT NULL AND (old.verdict<>1 OR old.participants IS DISTINCT FROM r.participants
          OR old.decided_plsn<>0 OR old.forgotten_plsn<>0
          OR old.chosen_plsn NOT IN (0,r.plsn))) THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='COMMIT choice conflicts with retained transaction history';
   END IF;
   INSERT INTO partdist.dtx_outcome(dtxid,coord_gsid,verdict,commit_ts,participants,chosen_plsn)
    VALUES(r.dtxid,p_coord,1,0,r.participants,r.plsn)
    ON CONFLICT(dtxid) DO UPDATE SET chosen_plsn=EXCLUDED.chosen_plsn;
  ELSIF r.kind=2 THEN
   IF r.verdict NOT IN (1,2) OR (r.verdict=1 AND r.commit_ts<=0)
      OR (r.verdict=2 AND r.commit_ts<>0)
      OR (old.dtxid IS NOT NULL AND (old.verdict<>r.verdict
          OR (old.participants IS DISTINCT FROM r.participants AND NOT (
              old.verdict=2 AND r.verdict=2 AND old.commit_ts=0 AND r.commit_ts=0
              AND r.participants='{}'::bigint[] AND old.decided_plsn>0))
          OR (old.decided_plsn>0 AND old.commit_ts<>r.commit_ts))) THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='terminal decision conflicts with retained transaction history';
   END IF;
   INSERT INTO partdist.dtx_outcome(dtxid,coord_gsid,verdict,commit_ts,participants,decided_plsn)
    VALUES(r.dtxid,p_coord,r.verdict,r.commit_ts,r.participants,r.plsn)
    ON CONFLICT(dtxid) DO UPDATE SET commit_ts=EXCLUDED.commit_ts,
     decided_plsn=CASE WHEN partdist.dtx_outcome.decided_plsn=0
                      THEN EXCLUDED.decided_plsn ELSE partdist.dtx_outcome.decided_plsn END;
  ELSE
   IF old.dtxid IS NULL OR old.decided_plsn=0 THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='FORGET lacks its original terminal decision';
   END IF;
   UPDATE partdist.dtx_outcome SET forgotten_plsn=greatest(forgotten_plsn,r.plsn)
    WHERE dtxid=r.dtxid;
  END IF;
 END LOOP;
 UPDATE partdist.dtx_outcome_replay SET plsn=p_upto WHERE coord_gsid=p_coord;
END $$;
REVOKE ALL ON FUNCTION partdist.dtx_reindex_outcomes(bigint,oid,bigint) FROM PUBLIC;

-- Replayed canonical outcomes win over delivery bookkeeping. A freshly
-- applied decision remains readable before the outcome cursor catches up.
-- An untimestamped COMMIT choice must never grant data visibility. Consensus
-- arbitration uses dtx_outcome after refreshing its complete committed bound.
CREATE OR REPLACE VIEW partdist.dtx_effective_decision AS
 SELECT dtxid,coord_gsid,verdict,commit_ts,participants,decided_plsn
 FROM partdist.dtx_outcome WHERE decided_plsn>0
 UNION ALL
 SELECT d.dtxid,d.coord_gsid,d.verdict,d.commit_ts,d.participants,d.decided_plsn
 FROM partdist.dtx_decision d
 WHERE d.decided_plsn>0
   AND NOT EXISTS(SELECT FROM partdist.dtx_outcome o WHERE o.dtxid=d.dtxid AND o.decided_plsn>0);
REVOKE ALL ON partdist.dtx_effective_decision FROM PUBLIC;

-- Positive outcomes are immutable facts from this replica's committed log,
-- including after FORGET. The existing inquiry caller tries all coordinator
-- replicas, so no peer SQL row is fabricated here and no recursive peer RPC
-- is needed. Absence on one replica is UNKNOWN, never an inferred ABORT or
-- an authoritative absence based only on an old leader's local term.
CREATE OR REPLACE FUNCTION partdist.dtx_peek(p_coord_gsid bigint,p_dtxid bigint)
RETURNS TABLE(verdict integer,commit_ts bigint)
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE local_oid oid; bound bigint; known partdist.dtx_outcome; matches boolean; native_outcome record;
BEGIN
 IF coalesce(p_coord_gsid,0)<=0 OR coalesce(p_dtxid,0)<=0 THEN RETURN; END IF;
 SELECT si.local_oid INTO local_oid FROM partdist.shard_identity si
  WHERE si.global_shard_id=p_coord_gsid;
 IF NOT FOUND THEN RETURN; END IF;
 -- Inspect native sealed history before considering legacy locators. Only
 -- a positive kind-10 final grants visibility; kind 7/8/9 remains unknown.
 SELECT * INTO native_outcome FROM partdist.dtx_driver_outcome_committed(p_coord_gsid,p_dtxid);
 IF FOUND THEN
  IF native_outcome.decided_plsn>0 THEN
   RETURN QUERY SELECT native_outcome.verdict::integer,native_outcome.commit_ts;
  END IF;
  RETURN;
 END IF;
 -- A positive immutable decision need not wait for an unrelated outcome
 -- replay writer. The SQL row is only a locator: independently re-read its
 -- committed descriptor and exact ParWAL payload before granting visibility.
 -- No cached SQL row, chosen-but-untimestamped COMMIT or uncommitted tail is
 -- sufficient. Missing outcomes still take the complete replay path below.
 SELECT o.* INTO known FROM partdist.dtx_outcome o
  WHERE o.dtxid=p_dtxid AND o.coord_gsid=p_coord_gsid AND o.decided_plsn>0;
 IF FOUND THEN
  -- committed_data pins the group for this transaction and independently
  -- checks that the requested PLSN is inside the complete committed prefix.
  -- Do not reopen/recover the same journal solely to obtain a second bound;
  -- the descriptor and its bound must come from this one guarded read.
  SELECT coalesce(bool_and(d.kind=2 AND d.dtxid=p_dtxid AND d.coord_gsid=p_coord_gsid
           AND d.verdict=known.verdict AND d.commit_ts=known.commit_ts
           AND d.participants IS NOT DISTINCT FROM known.participants),false) INTO matches
   FROM partdist.pg_raft_group_committed_data(p_coord_gsid,known.decided_plsn-1,known.decided_plsn) e
   CROSS JOIN LATERAL partdist.partwal_read_dtx_record_required(
    local_oid,e.plsn,e.info,e.flags,decode(e.record_hex,'hex')) d;
  IF matches IS DISTINCT FROM true THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='transaction outcome does not match its committed descriptor and ParWAL';
  END IF;
  RETURN QUERY SELECT known.verdict::integer,known.commit_ts;
  RETURN;
 END IF;
 -- Missing locators still require full replay through a durable boundary.
 bound:=partdist.pg_raft_group_committed_plsn(p_coord_gsid);
 IF bound IS NULL OR bound<0 THEN RETURN; END IF;
 -- A concurrent projector may hold this row through transaction end.
 -- Missing evidence on this replica is UNKNOWN. An inquiry can try another
 -- current member while the writer completes; recovery writers still wait.
 IF EXISTS(SELECT FROM partdist.dtx_outcome_replay WHERE coord_gsid=p_coord_gsid AND plsn<bound)
    AND NOT EXISTS(SELECT FROM partdist.dtx_outcome_replay WHERE coord_gsid=p_coord_gsid
                   FOR UPDATE SKIP LOCKED) THEN RETURN; END IF;
 PERFORM partdist.dtx_reindex_outcomes(p_coord_gsid,local_oid,bound);
 RETURN QUERY SELECT o.verdict::integer,o.commit_ts FROM partdist.dtx_outcome o
  WHERE o.dtxid=p_dtxid AND o.coord_gsid=p_coord_gsid AND o.decided_plsn>0;
END $fn$;
COMMENT ON FUNCTION partdist.dtx_peek(bigint,bigint) IS
 'Return a positive canonical terminal outcome, including its original timestamp after FORGET, from any healthy coordinator replica. Missing outcome is unknown; no decision is written and no peer delivery row is manufactured.';

-- Network inquiries bind the contacted endpoint to locally committed RNI,
-- not just DNS, a superuser password or the existence of a decision table.
CREATE OR REPLACE FUNCTION partdist.dtx_peek_identity(
 p_identity jsonb,p_coord bigint,p_dtxid bigint)
RETURNS TABLE(verdict integer,commit_ts bigint)
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE own jsonb;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='identity-bound transaction inquiry requires the internal administrator';
 END IF;
 own:=partdist.pg_raft_node_identity_status();
 IF p_identity IS NULL OR jsonb_typeof(p_identity)<>'object'
    OR (SELECT count(*) FROM jsonb_object_keys(p_identity))<>4
    OR NOT(p_identity ?& ARRAY['cluster_uuid','node_id','system_identifier','incarnation'])
    OR own->>'state' IS DISTINCT FROM 'active' OR NOT(own @> p_identity) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='transaction inquiry endpoint identity differs from committed registration';
 END IF;
 RETURN QUERY SELECT d.verdict,d.commit_ts FROM partdist.dtx_peek(p_coord,p_dtxid) d;
END $fn$;
REVOKE ALL ON FUNCTION partdist.dtx_peek_identity(jsonb,bigint,bigint) FROM PUBLIC;

-- Rebuild the delivery indexes only from committed outcomes. Preserve newer
-- apply rows beyond this bound, and never treat a cached SQL row as a decision.
CREATE OR REPLACE FUNCTION partdist.dtx_reindex_committed(
    p_coord bigint,p_oid oid,p_upto bigint) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE from_plsn bigint;
BEGIN
    PERFORM partdist.dtx_reindex_outcomes(p_coord,p_oid,p_upto);
    INSERT INTO partdist.dtx_decision_replay(coord_gsid) VALUES(p_coord) ON CONFLICT DO NOTHING;
    SELECT plsn INTO STRICT from_plsn FROM partdist.dtx_decision_replay
      WHERE coord_gsid=p_coord FOR UPDATE;
    IF from_plsn>p_upto THEN
        RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='delivery replay cursor exceeds committed history';
    END IF;
    -- A conflicting coordinator cannot be repaired by overwriting another
    -- group's transaction. The canonical outcome index has the same invariant.
    IF EXISTS(SELECT FROM partdist.dtx_outcome o JOIN partdist.dtx_decision d USING(dtxid)
              WHERE o.coord_gsid=p_coord AND d.coord_gsid<>p_coord)
       OR EXISTS(SELECT FROM partdist.dtx_outcome o JOIN partdist.dtx_commit_decided d USING(dtxid)
              WHERE o.coord_gsid=p_coord AND d.coord_gsid<>p_coord) THEN
        RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='delivery projection changes transaction coordinator';
    END IF;
    INSERT INTO partdist.dtx_commit_decided(dtxid,coord_gsid,participants,decided_plsn)
      SELECT o.dtxid,o.coord_gsid,o.participants,o.chosen_plsn FROM partdist.dtx_outcome o
      WHERE o.coord_gsid=p_coord AND o.chosen_plsn>0 AND o.forgotten_plsn=0
        AND NOT EXISTS(SELECT FROM partdist.dtx_commit_decided d WHERE d.dtxid=o.dtxid
          AND d.coord_gsid=o.coord_gsid AND d.participants IS NOT DISTINCT FROM o.participants
          AND d.decided_plsn=o.chosen_plsn)
      ON CONFLICT(dtxid) DO UPDATE SET participants=EXCLUDED.participants,
        decided_plsn=EXCLUDED.decided_plsn;
    INSERT INTO partdist.dtx_decision(dtxid,coord_gsid,verdict,commit_ts,participants,decided_plsn)
      SELECT o.dtxid,o.coord_gsid,o.verdict,o.commit_ts,o.participants,o.decided_plsn
      FROM partdist.dtx_outcome o WHERE o.coord_gsid=p_coord AND o.decided_plsn>0 AND o.forgotten_plsn=0
        AND NOT EXISTS(SELECT FROM partdist.dtx_decision d WHERE d.dtxid=o.dtxid
          AND d.coord_gsid=o.coord_gsid AND d.verdict=o.verdict AND d.commit_ts=o.commit_ts
          AND d.participants IS NOT DISTINCT FROM o.participants AND d.decided_plsn=o.decided_plsn)
      ON CONFLICT(dtxid) DO UPDATE SET verdict=EXCLUDED.verdict,commit_ts=EXCLUDED.commit_ts,
        participants=EXCLUDED.participants,decided_plsn=EXCLUDED.decided_plsn,acked='{}'::bigint[];
    -- The anti-joins avoid touching identical rows, preserving verified ACKs
    -- and avoiding locks held by unrelated delivery work. Changed rows lose
    -- their ACKs: delivery must confirm the original canonical participants.
    DELETE FROM partdist.dtx_decision d WHERE d.coord_gsid=p_coord AND d.decided_plsn<=p_upto
      AND NOT EXISTS(SELECT FROM partdist.dtx_outcome o WHERE o.dtxid=d.dtxid
        AND o.coord_gsid=p_coord AND o.decided_plsn>0 AND o.forgotten_plsn=0);
    DELETE FROM partdist.dtx_commit_decided d WHERE d.coord_gsid=p_coord AND d.decided_plsn<=p_upto
      AND NOT EXISTS(SELECT FROM partdist.dtx_outcome o WHERE o.dtxid=d.dtxid
        AND o.coord_gsid=p_coord AND o.chosen_plsn>0 AND o.forgotten_plsn=0);
    UPDATE partdist.dtx_decision_replay SET plsn=p_upto WHERE coord_gsid=p_coord AND plsn<>p_upto;
END $$;
CREATE TABLE IF NOT EXISTS partdist.dtx_coord_tx (
    dtxid bigint PRIMARY KEY,
    coord_gsid bigint NOT NULL,
    phase text NOT NULL DEFAULT 'OPEN' CHECK (phase IN ('OPEN','PREPARE','ABORT')),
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
-- Retry positions are independent scheduling hints. Upgrading an old catalog
-- starts each new scan at zero without changing any decision or receipt.
DO $cursor_upgrade$
BEGIN
 IF (SELECT count(*) FROM pg_attribute WHERE attrelid='partdist.dtx_dispatch_cursor'::regclass
      AND attname IN ('last_rejected_id','last_chosen_id','last_driver_id') AND NOT attisdropped) <> 3 THEN
  ALTER TABLE partdist.dtx_dispatch_cursor
    ADD COLUMN IF NOT EXISTS last_rejected_id bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS last_chosen_id bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS last_driver_id bigint NOT NULL DEFAULT 0;
 END IF;
END $cursor_upgrade$;
-- Delivery scheduling only, never an outcome or FORGET certificate. Older
-- presumed ABORT records may legitimately have no participant set and must
-- retain their canonical history. Replaying those records in a tight loop
-- must not starve the client prepare/decision requests that share the log.
-- A missing/rolled-back hint merely causes an earlier idempotent delivery.
CREATE TABLE IF NOT EXISTS partdist.dtx_dispatch_retry (
    dtxid bigint PRIMARY KEY CHECK(dtxid>0),
    coord_gsid bigint NOT NULL CHECK(coord_gsid>0),
    decided_plsn bigint NOT NULL CHECK(decided_plsn>0),
    next_attempt timestamptz NOT NULL
);
REVOKE ALL ON partdist.dtx_dispatch_retry FROM PUBLIC;
-- Reinstalling functions must not lock the existing dispatcher cursor for
-- the duration of an unrelated in-flight RPC. Its committed visible row is
-- sufficient; ON CONFLICT still handles concurrent first initialization.
INSERT INTO partdist.dtx_dispatch_cursor(singleton)
SELECT true WHERE NOT EXISTS(SELECT FROM partdist.dtx_dispatch_cursor WHERE singleton)
ON CONFLICT DO NOTHING;

CREATE OR REPLACE FUNCTION partdist.dtx_rpc(text,integer,text) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_rpc' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_tso_rpc(text) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_tso_rpc' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_self(text) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_self' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_wait_votes(bigint,integer) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_wait_votes' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_commit_ts() RETURNS bigint
AS '$libdir/pg_partdist', 'partdist_dtx_commit_ts' LANGUAGE c VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_pending_exists(bigint) RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_dtx_pending_exists' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.shard_is_prepared(oid,bigint) RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_shard_is_prepared' LANGUAGE c STRICT VOLATILE;
COMMENT ON FUNCTION partdist.shard_clog_status(oid,bigint) IS
    'Shard-local clog: 0=IN_PROGRESS (including prepared transactions), 2=COMMITTED, 3=ABORTED. Two-phase membership is independent; numeric codes retain the existing disk format.';
CREATE OR REPLACE FUNCTION partdist.dtx_branch_begin(text) RETURNS void
AS '$libdir/pg_partdist', 'partdist_dtx_branch_begin' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.confirm_drop_catalog_task() RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_confirm_drop_catalog_task' LANGUAGE c VOLATILE;
REVOKE ALL ON FUNCTION partdist.confirm_drop_catalog_task() FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.dtx_branch_ready() RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_dtx_branch_ready' LANGUAGE c VOLATILE;
-- Original socket inventory is not a prepared vote or a SQL authority.
CREATE OR REPLACE FUNCTION partdist.dtx_branch_inventory() RETURNS jsonb
AS '$libdir/pg_partdist', 'partdist_dtx_branch_inventory' LANGUAGE c VOLATILE;
REVOKE ALL ON FUNCTION partdist.dtx_branch_inventory() FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.dtx_router_hooks_ready() RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_dtx_router_hooks_ready' LANGUAGE c STABLE;
CREATE OR REPLACE FUNCTION partdist.dtx_driver_protocol_status() RETURNS jsonb
AS '$libdir/pg_partdist', 'partdist_dtx_driver_protocol_status' LANGUAGE c STABLE;
REVOKE ALL ON FUNCTION partdist.dtx_driver_protocol_status() FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.dtx_assert_standalone_add() RETURNS void
AS '$libdir/pg_partdist', 'partdist_dtx_assert_standalone_add' LANGUAGE c VOLATILE;
REVOKE ALL ON FUNCTION partdist.dtx_assert_standalone_add() FROM PUBLIC;
CREATE OR REPLACE PROCEDURE partdist.dtx_handoff() LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'dtx_handoff requires the pg_partdist utility hook';
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_route_claim(p_xid bigint, p_shard bigint)
RETURNS bigint LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $$
    INSERT INTO partdist.dtx_route AS r(gxid,coord_gsid) VALUES(p_xid,p_shard)
    ON CONFLICT(gxid) DO UPDATE SET coord_gsid=r.coord_gsid
    RETURNING coord_gsid
$$;

CREATE OR REPLACE FUNCTION partdist.dtx_enlist(p_xid bigint, p_coord bigint,
    p_gid text, p_host text, p_port integer, p_shards bigint[])
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE t partdist.dtx_coord_tx; old partdist.dtx_coord_branch;
BEGIN
    IF NOT EXISTS (SELECT FROM partdist.pg_raft_group_status()
                   WHERE group_id=p_coord AND state='leader') THEN
        RAISE EXCEPTION 'this node is not the coordinator shard leader';
    END IF;
    INSERT INTO partdist.dtx_coord_tx(dtxid,coord_gsid) VALUES(p_xid,p_coord)
    ON CONFLICT DO NOTHING;
    SELECT * INTO STRICT t FROM partdist.dtx_coord_tx WHERE dtxid=p_xid FOR UPDATE;
    IF partdist.pg_raft_dtx_driver_is_sealed(p_coord,p_xid) THEN
        RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original native driver participant set is already sealed',
            HINT='Resume the original sealed request; rolling back a SQL phase does not reopen the native participant set.';
    END IF;
    IF t.coord_gsid <> p_coord OR t.phase <> 'OPEN' THEN
        RAISE EXCEPTION 'coordinator changed or participant set already sealed';
    END IF;
    SELECT * INTO old FROM partdist.dtx_coord_branch WHERE dtxid=p_xid AND gid=p_gid;
    IF FOUND AND (old.hostname <> p_host OR old.port <> p_port OR
                  NOT (old.gsids <@ p_shards)) THEN
        RAISE EXCEPTION 'branch identity changed or shard set shrank';
    END IF;
    -- Branch readiness repeats enlistment. Keep the conflict row locked and
    -- write a new row version only when the registered shard array changes.
    INSERT INTO partdist.dtx_coord_branch(dtxid,gid,hostname,port,gsids)
    VALUES(p_xid,p_gid,p_host,p_port,p_shards)
    ON CONFLICT(dtxid,gid) DO UPDATE SET gsids=EXCLUDED.gsids
    WHERE dtx_coord_branch.gsids IS DISTINCT FROM EXCLUDED.gsids;
    RETURN true;
END $$;

-- Runs in an autonomous transaction. The row lock serializes enlistment and
-- sealing: after this commits, no new participant may silently join.
CREATE OR REPLACE FUNCTION partdist.dtx_seal(p_xid bigint)
RETURNS jsonb LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE t partdist.dtx_coord_tx; shards bigint[];
BEGIN
    SELECT * INTO STRICT t FROM partdist.dtx_coord_tx WHERE dtxid=p_xid FOR UPDATE;
    IF partdist.pg_raft_dtx_driver_is_sealed(t.coord_gsid,p_xid) THEN
        RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='sealed-driver transaction cannot use legacy participant sealing';
    END IF;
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
    IF t.phase<>'PREPARE' THEN
        UPDATE partdist.dtx_coord_tx SET phase='PREPARE' WHERE dtxid=p_xid;
    END IF;
    RETURN jsonb_build_object('coord',t.coord_gsid,'shards',to_jsonb(shards));
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_branch_command(p_xid bigint,p_gid text)
RETURNS text LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $$
BEGIN
    RETURN partdist.pg_raft_dtx_branch_command(p_xid,p_gid);
END;
$$;

CREATE OR REPLACE FUNCTION partdist.dtx_vote(p_xid bigint,p_gid text,p_ok boolean)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE phase_now text;
BEGIN
    SELECT phase INTO STRICT phase_now FROM partdist.dtx_coord_tx WHERE dtxid=p_xid FOR UPDATE;
    IF phase_now='ABORT' THEN RETURN false; END IF;
    IF p_ok AND phase_now <> 'PREPARE' THEN RAISE EXCEPTION 'unexpected prepare vote'; END IF;
    UPDATE partdist.dtx_coord_branch SET vote=p_ok
      WHERE dtxid=p_xid AND gid=p_gid AND (vote IS NULL OR vote=p_ok);
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown branch or conflicting vote'; END IF;
    RETURN true;
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_votes(p_xid bigint)
RETURNS text LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $$
    SELECT CASE WHEN count(*)=0 THEN 'WAIT'
                WHEN bool_or(vote IS FALSE) THEN 'ABORT'
                WHEN count(*)=count(vote) AND bool_and(vote) THEN 'READY'
                ELSE 'WAIT' END
    FROM partdist.dtx_coord_branch WHERE dtxid=p_xid
$$;

-- A branch that ended with ERROR/ROLLBACK sends an immutable negative vote,
-- including before the router ever called COMMIT. Freeze its known set in a
-- separate committed transaction before the dispatcher writes Raft ABORT.
-- No timeout, missing vote, SQL index absence or client disconnect is itself
-- an abort authority. The normal durable decision path arbitrates COMMIT.
CREATE OR REPLACE FUNCTION partdist.dtx_rejected_plan(p_xid bigint)
RETURNS jsonb LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE t partdist.dtx_coord_tx; shards bigint[];
BEGIN
    SELECT * INTO t FROM partdist.dtx_coord_tx WHERE dtxid=p_xid FOR UPDATE;
    IF NOT FOUND OR NOT EXISTS(SELECT FROM partdist.dtx_coord_branch
                               WHERE dtxid=p_xid AND vote IS FALSE) THEN RETURN NULL; END IF;
    -- Former coordinators retain negative votes across leader/replica moves.
    -- Freezing a local registration grants no voting authority; the actual
    -- current leader alone may persist its decision through the normal path.
    IF EXISTS(SELECT FROM partdist.dtx_commit_decided WHERE dtxid=p_xid)
       OR EXISTS(SELECT FROM partdist.dtx_decision WHERE dtxid=p_xid AND verdict=1) THEN
        RAISE EXCEPTION USING ERRCODE='XX001', MESSAGE='negative branch vote conflicts with a COMMIT decision';
    END IF;
    SELECT array_agg(DISTINCT s ORDER BY s) INTO shards
    FROM partdist.dtx_coord_branch b CROSS JOIN LATERAL unnest(b.gsids) s
    WHERE b.dtxid=p_xid;
    IF coalesce(cardinality(shards),0)=0 THEN
        RAISE EXCEPTION 'rejected transaction has no enrolled shard';
    END IF;
    IF NOT t.coord_gsid=ANY(shards) THEN
        -- Claiming the first-shard route and enrolling its branch are separate
        -- RPCs. A different enrolled branch can already have voted against
        -- the transaction when the first enlistment fails. Include the exact
        -- claimed coordinator in the ABORT record, without fabricating a vote.
        IF partdist.dtx_tso_rpc(format(
            'SELECT coord_gsid FROM partdist.dtx_route WHERE gxid=%s',p_xid))
            IS DISTINCT FROM t.coord_gsid::text THEN
            RAISE EXCEPTION 'rejected transaction lacks its original first-shard route';
        END IF;
        SELECT array_agg(s ORDER BY s) INTO shards
          FROM unnest(array_append(shards,t.coord_gsid)) AS u(s);
    END IF;
    UPDATE partdist.dtx_coord_tx SET phase='ABORT' WHERE dtxid=p_xid;
    RETURN jsonb_build_object('coord',t.coord_gsid,'shards',to_jsonb(shards));
END $$;
REVOKE ALL ON FUNCTION partdist.dtx_rejected_plan(bigint) FROM PUBLIC;

-- The only normal-path prepare driver. The router forwards one client COMMIT
-- here; it neither passes a participant list nor collects the prepare votes.
CREATE OR REPLACE FUNCTION partdist.dtx_record_commit(p_coord bigint,p_xid bigint,
    p_shards bigint[],p_cts bigint) RETURNS bigint
LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE v integer; result bigint; outcome partdist.dtx_outcome;
BEGIN
    PERFORM pg_advisory_xact_lock(p_xid);
    IF p_cts <= 0 THEN RAISE EXCEPTION 'invalid commit timestamp'; END IF;
    -- Busy background refresh is not proof of an absent canonical choice.
    -- The foreground prerequisite waits or raises; only then validate history.
    PERFORM partdist.dtx_refresh_required(p_coord);
    SELECT * INTO outcome FROM partdist.dtx_outcome WHERE dtxid=p_xid;
    IF NOT FOUND OR outcome.coord_gsid<>p_coord OR outcome.verdict<>1
       OR outcome.participants IS DISTINCT FROM p_shards THEN
        RAISE EXCEPTION 'COMMIT decision must precede its timestamp with the original coordinator and participants';
    END IF;
    -- A delayed timestamp request after FORGET returns the original CTS;
    -- delivery-table GC never allocates another timestamp or rewrites history.
    IF outcome.decided_plsn>0 THEN RETURN outcome.commit_ts; END IF;
    IF outcome.chosen_plsn<=0 THEN RAISE EXCEPTION 'COMMIT choice is not durable'; END IF;
    v:=partdist.dtx_decide(p_coord,p_xid,1,p_shards,p_cts);
    IF v IS DISTINCT FROM 1 THEN RAISE EXCEPTION 'coordinator rejected commit'; END IF;
    SELECT commit_ts INTO STRICT result FROM partdist.dtx_effective_decision WHERE dtxid=p_xid;
    RETURN result;
END $$;

-- Also used after a crash between durable COMMIT and timestamp attachment.
-- No failure here can change the already chosen COMMIT into ABORT.
CREATE OR REPLACE FUNCTION partdist.dtx_complete_commit(p_xid bigint)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE d partdist.dtx_commit_decided; cts bigint;
BEGIN
    SELECT commit_ts INTO cts FROM partdist.dtx_effective_decision WHERE dtxid=p_xid AND verdict=1;
    IF FOUND THEN RETURN cts; END IF;
    SELECT * INTO STRICT d FROM partdist.dtx_commit_decided WHERE dtxid=p_xid;
    IF NOT EXISTS(SELECT FROM partdist.pg_raft_group_status()
                  WHERE group_id=d.coord_gsid AND state='leader') THEN
        RAISE EXCEPTION 'coordinator lost leadership before timestamp attachment';
    END IF;
    cts:=partdist.dtx_commit_ts();
    -- The caller runs on the first shard in its own control transaction.
    -- Complete under that request's deadline and commit before ReadyForQuery.
    RETURN partdist.dtx_record_commit(d.coord_gsid,p_xid,d.participants,cts);
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_coordinate(p_xid bigint)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE plan jsonb; coord bigint; shards bigint[]; votes text; cts bigint;
        timeout_ms integer;
BEGIN
    -- A retry must return the same timestamp, never allocate a second one.
    SELECT commit_ts INTO cts FROM partdist.dtx_effective_decision WHERE dtxid=p_xid AND verdict=1;
    IF FOUND THEN RETURN cts; END IF;
    IF EXISTS(SELECT FROM partdist.dtx_commit_decided WHERE dtxid=p_xid) THEN
        RETURN partdist.dtx_complete_commit(p_xid);
    END IF;
    plan:=partdist.dtx_self(format('SELECT partdist.dtx_seal(%s)',p_xid))::jsonb;
    coord:=(plan->>'coord')::bigint;
    SELECT array_agg(x::bigint) INTO shards FROM jsonb_array_elements_text(plan->'shards') x;
    SELECT coalesce((SELECT setting::integer FROM pg_settings
                     WHERE name='shardpg.prepare_timeout_ms'),30000) INTO timeout_ms;
    -- Keep one scoped control socket for the vote barrier. Each poll is still
    -- a separate committed transaction, so concurrent durable votes become
    -- visible even if the parent uses a repeatable-read snapshot. Connection
    -- failure never triggers transparent reconnect/re-execution.
    -- The participant vote deadline starts after the prepare command is published.
    votes:=partdist.dtx_wait_votes(p_xid,timeout_ms);
    IF votes IS DISTINCT FROM 'READY' THEN
        PERFORM partdist.dtx_self(format('SELECT partdist.dtx_decide(%s,%s,2,%L::bigint[],0)',
                                        coord,p_xid,shards));
        RAISE EXCEPTION 'participant prepare failed or timed out';
    END IF;
    IF partdist.dtx_self(format('SELECT partdist.dtx_choose_commit(%s,%s,%L::bigint[])',
                                coord,p_xid,shards))::integer IS DISTINCT FROM 1 THEN
        RAISE EXCEPTION 'coordinator rejected COMMIT decision';
    END IF;
    -- The autonomous request above has committed kind 6 to a quorum BEFORE
    -- asking TSO. Only the subsequent timestamped record may be broadcast.
    RETURN partdist.dtx_complete_commit(p_xid);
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
    IF partdist.dtx_pending_exists(p_xid) THEN RETURN false; END IF;
    -- Registration is a locator only. Native sealed branches, including a
    -- catalog-only driver, remain discoverable after that SQL row is lost.
    -- The core's original GXACT verifier still authorizes each completion.
    FOR b IN
        SELECT p.gid FROM partdist.dtx_participant p
        JOIN pg_prepared_xacts x USING(gid)
        WHERE p.dtxid=p_xid AND x.database=current_database()
        UNION
        SELECT x.gid FROM pg_prepared_xacts x
        WHERE x.database=current_database()
          AND x.gid ~ format('^shardpg_fc_%s_%s_[1-9][0-9]*$',p_xid,p_coord)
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
    RETURN true;
END $$;

-- Run on coordinator leaders, outside the client request. The Raft-replicated
-- decision is the outbox: leadership changes need no router-local queue.
-- Rejected registrations may also be forwarded by former coordinators. Bind
-- that request to the exact node incarnation in committed address history
-- before allowing any decision on the receiver.
CREATE OR REPLACE FUNCTION partdist.dtx_rejected_decide(
    p_identity jsonb,p_coord bigint,p_xid bigint,p_shards bigint[])
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE actual jsonb;
BEGIN
    IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
        RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='rejected decision requires the internal administrator';
    END IF;
    actual:=partdist.pg_raft_node_identity_status();
    IF p_identity IS NULL OR jsonb_typeof(p_identity) IS DISTINCT FROM 'object'
       OR NOT(p_identity ?& ARRAY['cluster_uuid','node_id','system_identifier','incarnation'])
       OR (SELECT count(*) FROM jsonb_object_keys(p_identity))<>4
       OR actual->>'state' IS DISTINCT FROM 'active' OR NOT(actual @> p_identity)
       OR coalesce(p_coord,0)<=0 OR coalesce(p_xid,0)<=0
       OR coalesce(cardinality(p_shards),0)=0 OR (p_coord=ANY(p_shards)) IS DISTINCT FROM true
       OR array_position(p_shards,NULL) IS NOT NULL THEN
        RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='rejected decision endpoint identity or original transaction differs';
    END IF;
    RETURN partdist.dtx_decide(p_coord,p_xid,2,p_shards,0);
END $$;
REVOKE ALL ON FUNCTION partdist.dtx_rejected_decide(jsonb,bigint,bigint,bigint[]) FROM PUBLIC;

-- Decision fanout is bound to committed node incarnations, never node_map.
-- The sender proves the canonical decision; the receiver retains native and
-- per-shard completion checks. This wrapper cannot grant voting membership.
CREATE OR REPLACE FUNCTION partdist.dtx_finish_decision_identity(
 p_identity jsonb,p_xid bigint,p_coord bigint,p_verdict integer,p_cts bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE actual jsonb;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='decision delivery requires the internal administrator';
 END IF;
 actual:=partdist.pg_raft_node_identity_status();
 IF p_identity IS NULL OR jsonb_typeof(p_identity) IS DISTINCT FROM 'object'
    OR NOT(p_identity ?& ARRAY['cluster_uuid','node_id','system_identifier','incarnation'])
    OR (SELECT count(*) FROM jsonb_object_keys(p_identity))<>4
    OR actual->>'state' IS DISTINCT FROM 'active' OR NOT(actual @> p_identity)
    OR coalesce(p_xid,0)<=0 OR coalesce(p_coord,0)<=0
    OR p_verdict IS NULL OR p_verdict NOT IN (1,2)
    OR p_cts IS NULL OR (p_verdict=1 AND p_cts<=0) OR (p_verdict=2 AND p_cts<>0) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='decision delivery endpoint identity or terminal decision differs';
 END IF;
 RETURN partdist.dtx_finish_decision(p_xid,p_coord,p_verdict,p_cts);
END $fn$;
REVOKE ALL ON FUNCTION partdist.dtx_finish_decision_identity(jsonb,bigint,bigint,integer,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.dtx_deliver_terminal(
 p_xid bigint,p_coord bigint,p_verdict integer,p_cts bigint)
RETURNS TABLE(delivered integer,complete boolean) LANGUAGE plpgsql VOLATILE
SET search_path=pg_catalog,partdist AS $fn$
DECLARE registered jsonb; expected jsonb; reply text; inventory jsonb; active_count integer:=0;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='decision fanout requires the internal administrator';
 END IF;
 inventory:=partdist.pg_raft_registered_node_identities();
 -- A lagging local control prefix must not let a former coordinator forget
 -- an enrolled endpoint that is absent from its current identity view. A
 -- retired node cannot retain a live registration under the drain protocol.
 IF EXISTS(SELECT FROM partdist.dtx_coord_branch b WHERE b.dtxid=p_xid
     AND NOT EXISTS(SELECT FROM jsonb_array_elements(inventory) x
         WHERE x->>'state'='active' AND x->>'hostname'=b.hostname
           AND (x->>'port')::integer=b.port)) THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE='decision identity inventory does not cover every original enrolled endpoint',
   HINT='Retain the original registration and recover the committed control identity history before retrying delivery.';
 END IF;
 delivered:=0;complete:=true;
 FOR registered IN SELECT value FROM jsonb_array_elements(inventory) LOOP
  IF registered->>'state'='retired' OR registered->>'state'='staging' THEN CONTINUE; END IF;
  IF registered->>'state' IS DISTINCT FROM 'active'
     OR coalesce(registered->>'hostname','')=''
     OR coalesce((registered->>'port')::integer,0) NOT BETWEEN 1 AND 65535 THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='decision fanout requires the complete committed active address inventory';
  END IF;
  active_count:=active_count+1;
  expected:=jsonb_build_object('cluster_uuid',registered->>'cluster_uuid',
   'node_id',(registered->>'node_id')::integer,'system_identifier',registered->>'system_identifier',
   'incarnation',registered->>'incarnation');
  BEGIN
   reply:=partdist.dtx_rpc(registered->>'hostname',(registered->>'port')::integer,
    format('SELECT partdist.dtx_finish_decision_identity(%L::jsonb,%s,%s,%s,%s)',
     expected,p_xid,p_coord,p_verdict,p_cts));
   IF reply='t' THEN delivered:=delivered+1; ELSE complete:=false; END IF;
  EXCEPTION WHEN OTHERS THEN
   complete:=false;
   RAISE LOG 'VACU transaction % delivery to node % awaits retry (SQLSTATE %): %',
    p_xid,registered->>'node_id',SQLSTATE,SQLERRM;
  END;
 END LOOP;
 IF active_count=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='decision fanout has no committed active nodes';
 END IF;
 RETURN NEXT;
END $fn$;
REVOKE ALL ON FUNCTION partdist.dtx_deliver_terminal(bigint,bigint,integer,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.dtx_dispatch()
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE d record; n record; delivered integer:=0; result text; complete boolean;
        cursor_id bigint; rejected_cursor bigint; chosen_cursor bigint; remote_detail text;
        rejected jsonb; rejected_shards bigint[]; target record;
        registered jsonb; expected_identity jsonb; canonical record; delivery record;
BEGIN
    IF NOT pg_try_advisory_xact_lock(1936745540,1) THEN RETURN 0; END IF;
    -- Autonomous refresh releases its index locks before timestamp completion
    -- makes another local RPC. It also repairs indexes lost after quorum commit.
    FOR d IN SELECT group_id FROM partdist.pg_raft_group_status()
             WHERE state='leader' AND group_id>0
    LOOP
        BEGIN
            PERFORM partdist.dtx_self(format('SELECT partdist.dtx_refresh(%s)',d.group_id));
        EXCEPTION WHEN OTHERS THEN NULL;
        END;
    END LOOP;
    delivered:=delivered+partdist.dtx_dispatch_driver_terminals();
    SELECT last_id,last_rejected_id,last_chosen_id INTO STRICT cursor_id,rejected_cursor,chosen_cursor
      FROM partdist.dtx_dispatch_cursor WHERE singleton;
    -- The client can abort before sealing or can fail during a read. Those
    -- branches never enter PREPARE, but their independent negative votes
    -- still need a durable terminal decision and ordinary dispatch cleanup.
    FOR d IN SELECT t.dtxid FROM partdist.dtx_coord_tx t
             WHERE EXISTS(SELECT FROM partdist.dtx_coord_branch b
                 WHERE b.dtxid=t.dtxid AND b.vote IS FALSE)
               -- Existing terminal locators go through the canonical proof
               -- and delivery loop below. Re-arbitrating their negative vote
               -- needlessly requires a new leader barrier before cleanup.
               -- The locator alone never authorizes delivery or deletion.
               AND NOT EXISTS(SELECT FROM partdist.dtx_outcome o
                   WHERE o.dtxid=t.dtxid AND o.coord_gsid=t.coord_gsid
                     AND o.decided_plsn>0)
             ORDER BY (t.dtxid <= rejected_cursor),t.dtxid LIMIT 1
    LOOP
        UPDATE partdist.dtx_dispatch_cursor SET last_rejected_id=d.dtxid WHERE singleton;
        BEGIN
            rejected:=partdist.dtx_self(format(
                'SELECT coalesce(partdist.dtx_rejected_plan(%s)::text,''null'')',d.dtxid))::jsonb;
            IF rejected IS NULL OR rejected='null'::jsonb THEN CONTINUE; END IF;
            SELECT array_agg(x::bigint) INTO rejected_shards
              FROM jsonb_array_elements_text(rejected->'shards') x;
            SELECT addr.node_id,addr.hostname,addr.port INTO STRICT target
              FROM partdist.partition_map p JOIN partdist.node_map addr ON addr.node_id=p.primary_node
              WHERE p.partition_id=(rejected->>'coord')::oid AND addr.status='active';
            registered:=partdist.pg_raft_registered_node_identity(target.node_id);
            IF registered->>'state' IS DISTINCT FROM 'active'
               OR registered->>'hostname' IS DISTINCT FROM target.hostname
               OR registered->>'port' IS DISTINCT FROM target.port::text THEN
                RAISE EXCEPTION 'rejected transaction route differs from committed node identity';
            END IF;
            expected_identity:=jsonb_build_object('cluster_uuid',registered->>'cluster_uuid',
                'node_id',target.node_id,'system_identifier',registered->>'system_identifier',
                'incarnation',registered->>'incarnation');
            result:=partdist.dtx_rpc(target.hostname,target.port,
                format('SELECT partdist.dtx_rejected_decide(%L::jsonb,%s,%s,%L::bigint[])',
                       expected_identity,(rejected->>'coord')::bigint,d.dtxid,rejected_shards));
            IF result IS DISTINCT FROM '2' THEN
                RAISE EXCEPTION 'rejected transaction did not acquire a durable ABORT decision';
            END IF;
            IF target.node_id<>current_setting('pg_raft.node_id')::integer THEN
                -- The old coordinator must not propose into its retired
                -- replica. The reply above follows current-term quorum and
                -- terminal-slot arbitration on the new leader. A lost reply
                -- retains the original registration and votes for retry.
                SELECT * INTO STRICT delivery FROM partdist.dtx_deliver_terminal(
                    d.dtxid,(rejected->>'coord')::bigint,2,0);
                complete:=delivery.complete;delivered:=delivered+delivery.delivered;
                IF complete THEN
                    -- Keep the local retry source if route removal fails or
                    -- its reply is lost. The exact deletion is idempotent.
                    result:=partdist.dtx_tso_rpc(format(
                        'WITH removed AS (DELETE FROM partdist.dtx_route WHERE gxid=%s AND coord_gsid=%s RETURNING 1) SELECT true',
                        d.dtxid,(rejected->>'coord')::bigint));
                    IF result IS DISTINCT FROM 't' THEN
                        RAISE EXCEPTION 'former coordinator could not confirm original route cleanup';
                    END IF;
                    DELETE FROM partdist.dtx_coord_branch WHERE dtxid=d.dtxid;
                    DELETE FROM partdist.dtx_coord_tx WHERE dtxid=d.dtxid;
                END IF;
            END IF;
        EXCEPTION WHEN OTHERS THEN
            -- Phase/negative votes and any independently durable decision
            -- survive this retry. Never delete evidence or overwrite COMMIT.
            GET STACKED DIAGNOSTICS remote_detail = PG_EXCEPTION_DETAIL;
            RAISE LOG 'VACU rejected transaction % awaits durable ABORT (SQLSTATE %): %',
                d.dtxid,SQLSTATE,SQLERRM USING DETAIL = coalesce(remote_detail,'');
        END;
    END LOOP;
    FOR d IN SELECT dd.dtxid FROM partdist.dtx_outcome dd
             JOIN partdist.pg_raft_group_status() g ON g.group_id=dd.coord_gsid
             WHERE g.state='leader' AND dd.chosen_plsn>0 AND dd.decided_plsn=0
             ORDER BY (dd.dtxid <= chosen_cursor),dd.dtxid LIMIT 1
    LOOP
        UPDATE partdist.dtx_dispatch_cursor SET last_chosen_id=d.dtxid WHERE singleton;
        BEGIN
            PERFORM partdist.dtx_self(format('SELECT partdist.dtx_complete_commit(%s)',d.dtxid));
        EXCEPTION WHEN OTHERS THEN
            -- TSO unavailable: retain COMMIT and retry; never broadcast ts=0.
            NULL;
        END;
    END LOOP;
    FOR d IN SELECT dd.* FROM partdist.dtx_outcome dd
             JOIN partdist.pg_raft_group_status() g ON g.group_id=dd.coord_gsid
             LEFT JOIN partdist.dtx_dispatch_retry retry ON retry.dtxid=dd.dtxid
             WHERE (g.state='leader' OR EXISTS(SELECT FROM partdist.dtx_coord_tx t
                    WHERE t.dtxid=dd.dtxid AND t.coord_gsid=dd.coord_gsid))
               AND dd.decided_plsn>0
               AND (dd.forgotten_plsn=0 OR EXISTS
                    (SELECT FROM partdist.dtx_coord_tx t WHERE t.dtxid=dd.dtxid))
               AND (retry.dtxid IS NULL OR retry.coord_gsid<>dd.coord_gsid
                    OR retry.decided_plsn<>dd.decided_plsn
                    OR retry.next_attempt<=clock_timestamp()
                    OR EXISTS(SELECT FROM partdist.dtx_coord_tx t WHERE t.dtxid=dd.dtxid))
             ORDER BY EXISTS(SELECT FROM partdist.dtx_coord_tx t WHERE t.dtxid=dd.dtxid) DESC,
                      (dd.dtxid <= cursor_id),dd.dtxid LIMIT 1
    LOOP
        UPDATE partdist.dtx_dispatch_cursor SET last_id=d.dtxid WHERE singleton;
        BEGIN
            -- A former coordinator still owns its local registration/votes.
            -- Its successor cannot delete those rows. Re-delivery of a positive
            -- immutable outcome is safe on either node, but only after checking
            -- the original committed descriptor and ParWAL, never just this SQL
            -- locator. No new decision/CTS or data-group proposal is made here.
            SELECT * INTO canonical FROM partdist.dtx_peek(d.coord_gsid,d.dtxid);
            IF NOT FOUND OR canonical.verdict IS DISTINCT FROM d.verdict::integer
               OR canonical.commit_ts IS DISTINCT FROM d.commit_ts THEN
                RAISE EXCEPTION USING ERRCODE='XX001',
                    MESSAGE='coordinator delivery locator differs from its canonical committed decision';
            END IF;
            SELECT * INTO STRICT delivery FROM partdist.dtx_deliver_terminal(
                d.dtxid,d.coord_gsid,d.verdict::integer,d.commit_ts);
            complete:=delivery.complete;delivered:=delivered+delivery.delivered;
            IF complete THEN
                BEGIN
                    result:=partdist.dtx_tso_rpc(format(
                        'WITH removed AS (DELETE FROM partdist.dtx_route WHERE gxid=%s AND coord_gsid=%s RETURNING 1) SELECT true',
                        d.dtxid,d.coord_gsid));
                    IF result IS DISTINCT FROM 't' THEN
                        RAISE EXCEPTION 'original route cleanup outcome is unknown';
                    END IF;
                    DELETE FROM partdist.dtx_coord_branch WHERE dtxid=d.dtxid;
                    DELETE FROM partdist.dtx_coord_tx WHERE dtxid=d.dtxid;
                EXCEPTION WHEN OTHERS THEN
                    -- Keep the original retry source until route removal is
                    -- confirmed. The canonical decision is never rolled back.
                    complete:=false;
                    RAISE LOG 'VACU transaction % route cleanup awaits retry (SQLSTATE %): %',
                        d.dtxid,SQLSTATE,SQLERRM;
                END;
            END IF;
            -- Retry failures promptly; periodically revisit even a confirmed
            -- delivery because a slow PREPARE may become visible later. No
            -- acknowledgement, terminal decision, or source cleanup is inferred
            -- from this timestamp. Newly registered coordinations bypass it.
            INSERT INTO partdist.dtx_dispatch_retry(dtxid,coord_gsid,decided_plsn,next_attempt)
            VALUES(d.dtxid,d.coord_gsid,d.decided_plsn,
                   clock_timestamp()+CASE WHEN complete THEN interval '60 seconds' ELSE interval '1 second' END)
            ON CONFLICT(dtxid) DO UPDATE SET coord_gsid=EXCLUDED.coord_gsid,
                decided_plsn=EXCLUDED.decided_plsn,next_attempt=EXCLUDED.next_attempt;
        EXCEPTION WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS remote_detail = PG_EXCEPTION_DETAIL;
            RAISE LOG 'VACU terminal delivery for transaction % is pending (SQLSTATE %): %',
                d.dtxid,SQLSTATE,SQLERRM USING DETAIL = coalesce(remote_detail,'');
        END;
    END LOOP;
    RETURN delivered;
END $$;

REVOKE ALL ON partdist.dtx_route,partdist.dtx_coord_tx,partdist.dtx_coord_branch,
    partdist.dtx_dispatch_cursor,partdist.dtx_commit_decided,partdist.dtx_decision_replay FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.dtx_rpc(text,integer,text),partdist.dtx_tso_rpc(text),
    partdist.dtx_self(text),partdist.dtx_wait_votes(bigint,integer),partdist.dtx_route_claim(bigint,bigint),
    partdist.dtx_enlist(bigint,bigint,text,text,integer,bigint[]),
    partdist.dtx_seal(bigint),partdist.dtx_vote(bigint,text,boolean),
    partdist.dtx_branch_command(bigint,text),partdist.dtx_votes(bigint),
    partdist.dtx_coordinate(bigint),partdist.dtx_dispatch(),
    partdist.dtx_record_commit(bigint,bigint,bigint[],bigint),
    partdist.dtx_complete_commit(bigint),
    partdist.dtx_reindex_committed(bigint,oid,bigint),
    partdist.dtx_finish_decision(bigint,bigint,integer,bigint) FROM PUBLIC;
