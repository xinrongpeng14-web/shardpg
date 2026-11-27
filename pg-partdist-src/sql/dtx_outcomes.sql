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
