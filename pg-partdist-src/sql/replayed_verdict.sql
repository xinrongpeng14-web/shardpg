-- A former leader must not append into its successor's stream. Finish its
-- native PREPARE only after the original branch's exact terminal marker is
-- independently committed, present in local ParWAL and durably replayed.
CREATE OR REPLACE FUNCTION partdist.terminal_marker_replayed(
 oid,bigint,bytea,bigint,bigint,bigint,integer,bigint)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','pg_partdist_terminal_marker_replayed';
REVOKE ALL ON FUNCTION partdist.terminal_marker_replayed(oid,bigint,bytea,bigint,bigint,bigint,integer,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.marker_branch_matches(bytea,bigint,bigint,bigint)
RETURNS boolean LANGUAGE C STRICT IMMUTABLE PARALLEL SAFE
AS '$libdir/pg_partdist','pg_partdist_marker_branch_matches';
REVOKE ALL ON FUNCTION partdist.marker_branch_matches(bytea,bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pending_finish_native_terminal(bigint)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_pending_finish_native_terminal';
REVOKE ALL ON FUNCTION partdist.pending_finish_native_terminal(bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pending_verdict_replayed(
 p_oid oid,p_gxid bigint,p_sxid bigint,p_sts bigint,p_verdict integer,p_cts bigint,
 p_dtxid bigint,p_coord bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE g bigint; upto bigint; r record; d record; data bytea; expected_info integer;
 transport_xid bigint; record_xid bigint; prepared boolean:=false; candidate boolean;
 preps jsonb:='{}'::jsonb; prep jsonb;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='pending branch recovery requires superuser';
 END IF;
 IF p_gxid IS NULL OR p_gxid<=0 OR p_sxid IS NULL OR p_sxid<3 OR p_sxid>4294967295
    OR p_sts IS NULL OR p_sts<=0 OR p_verdict IS NULL OR p_verdict NOT IN (1,2)
    OR p_dtxid IS NULL OR p_dtxid<=0 OR p_coord IS NULL OR p_coord<=0
    OR p_cts IS NULL OR (p_verdict=1 AND p_cts<=0) OR (p_verdict=2 AND p_cts<>0) THEN
  RETURN false;
 END IF;
 SELECT global_shard_id INTO g FROM partdist.shard_identity WHERE local_oid=p_oid;
 IF g IS NULL OR g<=0 THEN RETURN false; END IF;
 upto:=partdist.pg_raft_group_committed_plsn(g);
 IF upto IS NULL OR upto<=0 THEN RETURN false; END IF;
 expected_info:=CASE p_verdict WHEN 1 THEN 0 ELSE 32 END; -- XLOG_XACT_COMMIT / ABORT
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_records(g,0,upto)
           WHERE (flags=8 AND info=1) OR (flags=2 AND (info & 112) IN (16,expected_info))
           ORDER BY plsn LOOP
  IF (r.descriptor->>'partition_lsn')::bigint IS DISTINCT FROM r.plsn
     OR (r.descriptor->>'info')::integer IS DISTINCT FROM r.info
     OR (r.descriptor->>'flags')::integer IS DISTINCT FROM r.flags
     OR (r.descriptor->>'rmid')::integer IS DISTINCT FROM 1
     OR r.descriptor->>'orig_lsn' IS NULL OR r.descriptor->>'gxid' IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='terminal marker descriptor has incomplete header identity';
  END IF;
  data:=decode(r.record_hex,'hex');
  candidate:=false;
  record_xid:=(r.descriptor->>'gxid')::bigint;
  IF r.flags=8 THEN
   SELECT * INTO d FROM partdist.partwal_read_dtx_record_required(p_oid,r.plsn,r.info,r.flags,data);
   IF d.kind=1 AND d.dtxid=p_dtxid AND d.coord_gsid=p_coord THEN
    -- A logical transaction may have several native writers on this shard.
    -- Interleaved PREPARE records must not replace the identity of the branch
    -- already selected by its exact sxid and STS.
    IF record_xid IS NULL OR record_xid<=0 THEN
     RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared branch has no physical writer identity';
    END IF;
    preps:=preps || jsonb_build_object(record_xid::text,to_jsonb(r));
   END IF;
   CONTINUE;
  ELSIF (r.info & 112)=16 THEN
   IF partdist.marker_branch_matches(data,p_sxid,p_sts,0) THEN
    prep:=preps->record_xid::text;
    IF prep IS NULL THEN CONTINUE; END IF;
    IF prepared AND transport_xid IS DISTINCT FROM record_xid THEN
     RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared branch changes its original physical writer';
    END IF;
    transport_xid:=record_xid;
    IF partdist.pg_raft_verify_committed_parwal(p_oid,(prep->>'plsn')::bigint,
         (prep->'descriptor'->>'orig_lsn')::pg_lsn,1,1,8,transport_xid,
         decode(prep->>'record_hex','hex')) IS DISTINCT FROM (prep->>'plsn')::bigint THEN
     RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='pending branch PREPARE differs from committed physical history';
    END IF;
    candidate:=true;
   END IF;
  ELSE
   candidate:=prepared AND partdist.marker_branch_matches(data,p_sxid,p_sts,p_cts);
   IF candidate AND record_xid IS DISTINCT FROM transport_xid THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='terminal marker does not retain the original physical writer';
   END IF;
  END IF;
  IF NOT candidate THEN CONTINUE; END IF;
  -- This fixed function compares all header fields and payload and syncs
  -- before returning. It does not publish a peer match or change membership.
  IF partdist.pg_raft_verify_committed_parwal(p_oid,r.plsn,
       (r.descriptor->>'orig_lsn')::pg_lsn,1,r.info,r.flags,
       (r.descriptor->>'gxid')::bigint,data) IS DISTINCT FROM r.plsn THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='terminal marker ParWAL verification did not confirm its committed position';
  END IF;
  IF r.flags=2 AND (r.info & 112)=16 THEN prepared:=true; END IF;
  IF r.flags=2 AND (r.info & 112)=expected_info AND prepared THEN
   IF partdist.terminal_marker_replayed(p_oid,r.plsn,data,p_gxid,p_sxid,p_sts,p_verdict,p_cts)
      OR partdist.terminal_marker_replayed(p_oid,r.plsn,data,transport_xid,p_sxid,p_sts,p_verdict,p_cts) THEN
    RETURN true;
   END IF;
   -- A former leader may still hold the original native PREPARE.
   -- Its heap changes are already protected by PG WAL. Finish just its
   -- logical slot under the original pending/native writer proof; ordinary
   -- physical replay remains necessary before this replica serves traffic.
   IF partdist.pending_finish_native_terminal(transport_xid) THEN RETURN true; END IF;
   -- Followers replay lazily. An original native PREPARE has no client read
   -- routed here to trigger that work. Drive the normal replay worker only
   -- through this independently committed physical position, preserving all
   -- existing mapping, primary-role, structure and durable checkpoint guards.
   -- A timeout/error retains pending/native state; the original retry resumes.
   PERFORM partdist.replay_catchup(p_oid::regclass,r.plsn,30000);
   RETURN partdist.terminal_marker_replayed(p_oid,r.plsn,data,p_gxid,p_sxid,p_sts,p_verdict,p_cts)
      OR partdist.terminal_marker_replayed(p_oid,r.plsn,data,transport_xid,p_sxid,p_sts,p_verdict,p_cts);
  END IF;
 END LOOP;
 RETURN false;
END $fn$;
REVOKE ALL ON FUNCTION partdist.pending_verdict_replayed(oid,bigint,bigint,bigint,integer,bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.shard_clog_recovery_identity(oid,bigint)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','pg_partdist_shard_clog_recovery_identity';
REVOKE ALL ON FUNCTION partdist.shard_clog_recovery_identity(oid,bigint) FROM PUBLIC;

-- Locate the original coordinator and physical branch from committed data,
-- even after participant bookkeeping was forgotten on the new leader.
CREATE OR REPLACE FUNCTION partdist.prepared_branch_decision(p_oid oid,p_sxid bigint,p_sts bigint)
RETURNS TABLE(dtxid bigint,coord_gsid bigint,transport_gxid bigint,verdict integer,commit_ts bigint)
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE g bigint; upto bigint; r record; d record; data bytea;
 tx bigint; coord bigint; transport bigint; preps jsonb:='{}'::jsonb; prep jsonb; decided_v integer; decided_cts bigint;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='prepared branch recovery requires superuser';
 END IF;
 IF p_sts IS NULL OR p_sts<=0 OR p_sxid IS NULL OR p_sxid<3 OR p_sxid>4294967295 THEN RETURN; END IF;
 SELECT si.global_shard_id INTO g FROM partdist.shard_identity si WHERE si.local_oid=p_oid;
 IF g IS NULL OR g<=0 THEN RETURN; END IF;
 upto:=partdist.pg_raft_group_committed_plsn(g);
 IF upto IS NULL OR upto<=0 THEN RETURN; END IF;
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_prepare_candidates(g,0,upto)
           WHERE (flags=8 AND info=1) OR (flags=2 AND (info & 112)=16) ORDER BY plsn LOOP
  IF (r.descriptor->>'partition_lsn')::bigint IS DISTINCT FROM r.plsn
     OR (r.descriptor->>'info')::integer IS DISTINCT FROM r.info
     OR (r.descriptor->>'flags')::integer IS DISTINCT FROM r.flags
     OR (r.descriptor->>'rmid')::integer IS DISTINCT FROM 1
     OR r.descriptor->>'orig_lsn' IS NULL OR r.descriptor->>'gxid' IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared branch descriptor header is incomplete';
  END IF;
  data:=decode(r.record_hex,'hex');
  IF r.flags=8 THEN
   transport:=(r.descriptor->>'gxid')::bigint;
   IF coalesce(transport,0)<=0 THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared branch lacks its original physical identity';
   END IF;
   -- Concurrent physical writers may interleave PREPARE records and markers.
   -- Bind by transport identity; never just use the last transaction seen.
   -- Keep a locator in this already verified committed RDL view. Opening
   -- ParWAL separately for every unrelated PREPARE makes an exact read grow
   -- with all historical transactions. Decode and physically verify only
   -- the PREPARE selected by the exact marker/native-writer pair below.
   -- This map is not authority: neither its existence nor SQL visibility
   -- supplies an outcome, and no physical check of the selected pair is lost.
   preps:=preps || jsonb_build_object(transport::text,to_jsonb(r));
  ELSIF partdist.marker_branch_matches(data,p_sxid,p_sts,0) THEN
   transport:=(r.descriptor->>'gxid')::bigint;
   prep:=preps->transport::text;
   IF prep IS NULL THEN RETURN; END IF;
   SELECT * INTO d FROM partdist.partwal_read_dtx_record_required(p_oid,
       (prep->>'plsn')::bigint,1,8,decode(prep->>'record_hex','hex'));
   IF d.kind IS DISTINCT FROM 1 OR coalesce(d.dtxid,0)<=0 OR coalesce(d.coord_gsid,0)<=0 THEN
    RETURN;
   END IF;
   tx:=d.dtxid;coord:=d.coord_gsid;
   IF partdist.pg_raft_verify_committed_parwal(p_oid,(prep->>'plsn')::bigint,
       (prep->'descriptor'->>'orig_lsn')::pg_lsn,1,1,8,transport,
       decode(prep->>'record_hex','hex')) IS DISTINCT FROM (prep->>'plsn')::bigint THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared branch ParWAL did not match committed history';
   END IF;
   IF partdist.pg_raft_verify_committed_parwal(p_oid,r.plsn,
       (r.descriptor->>'orig_lsn')::pg_lsn,1,r.info,r.flags,transport,data) IS DISTINCT FROM r.plsn THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared marker ParWAL did not match committed history';
   END IF;
   -- Local committed coordinator history is the same positive authority as
   -- an identity-bound remote reply. Avoid a bounded self-RPC while this
   -- backend is already doing a checked read of that very replica.
   SELECT i.verdict,i.commit_ts INTO decided_v,decided_cts
    FROM partdist.dtx_peek(coord,tx) i;
   IF (decided_v=1 AND decided_cts>0) OR (decided_v=2 AND decided_cts=0) THEN
    RETURN QUERY SELECT tx,coord,transport,decided_v,decided_cts;
   ELSE
    RETURN QUERY SELECT tx,coord,transport,i.verdict,i.commit_ts
     FROM partdist.dtx_inquire(coord,tx) i
     WHERE (i.verdict=1 AND i.commit_ts>0) OR (i.verdict=2 AND i.commit_ts=0);
   END IF;
   RETURN;
  END IF;
 END LOOP;
END $fn$;
REVOKE ALL ON FUNCTION partdist.prepared_branch_decision(oid,bigint,bigint) FROM PUBLIC;
