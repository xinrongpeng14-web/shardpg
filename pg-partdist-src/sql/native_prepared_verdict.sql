-- Native PREPARE belongs to its original physical writer even after leadership
-- changes. Closing it must not propose another record on a former leader.
CREATE OR REPLACE FUNCTION partdist.prepared_marker_identity(bytea)
RETURNS jsonb LANGUAGE C STRICT IMMUTABLE PARALLEL SAFE
AS '$libdir/pg_partdist','pg_partdist_prepared_marker_identity';
REVOKE ALL ON FUNCTION partdist.prepared_marker_identity(bytea) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.native_clog_verdict_sync(oid,bigint,bigint,bigint,bigint,boolean,bigint)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','pg_partdist_native_clog_verdict_sync';
REVOKE ALL ON FUNCTION partdist.native_clog_verdict_sync(oid,bigint,bigint,bigint,bigint,boolean,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.readonly_marker_start(bytea)
RETURNS bigint LANGUAGE C STRICT IMMUTABLE PARALLEL SAFE
AS '$libdir/pg_partdist','pg_partdist_readonly_marker_start';
CREATE OR REPLACE FUNCTION partdist.readonly_marker_matches(bytea,bigint,bigint)
RETURNS boolean LANGUAGE C STRICT IMMUTABLE PARALLEL SAFE
AS '$libdir/pg_partdist','pg_partdist_readonly_marker_matches';
CREATE OR REPLACE FUNCTION partdist.confirm_existing_parwal(oid)
RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','pg_partdist_confirm_existing_parwal';
CREATE OR REPLACE FUNCTION partdist.append_readonly_terminal(oid,bigint,bytea,bigint,boolean)
RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','pg_partdist_append_readonly_terminal';
REVOKE ALL ON FUNCTION partdist.readonly_marker_start(bytea),partdist.readonly_marker_matches(bytea,bigint,bigint),
 partdist.confirm_existing_parwal(oid),partdist.append_readonly_terminal(oid,bigint,bytea,bigint,boolean) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.native_branch_verdict_verified(
 p_oid oid,p_dtxid bigint,p_coord bigint,p_transport bigint,p_verdict integer,p_cts bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE g bigint; upto bigint; r record; d record; data bytea; identity jsonb;
 prepared boolean:=false; sxid bigint; sts bigint; candidate_sts bigint; found_terminal boolean:=false; saw_data boolean:=false;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='native branch verification requires superuser';
 END IF;
 IF coalesce(p_dtxid,0)<=0 OR coalesce(p_coord,0)<=0 OR coalesce(p_transport,0)<=0
    OR p_verdict IS NULL OR p_verdict NOT IN (1,2) OR p_cts IS NULL
    OR (p_verdict=1 AND p_cts<=0) OR (p_verdict=2 AND p_cts<>0) THEN RETURN false; END IF;
 SELECT global_shard_id INTO g FROM partdist.shard_identity WHERE local_oid=p_oid;
 IF g IS NULL THEN RETURN false; END IF;
 upto:=partdist.pg_raft_group_committed_plsn(g);
 IF coalesce(upto,0)<=0 THEN RETURN false; END IF;
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_writer_records(g,0,upto,p_transport)
   WHERE (descriptor->>'gxid')::bigint=p_transport
     AND ((flags & 1)=1 OR (flags=8 AND info=1) OR (flags=2 AND (info & 112) IN (0,16,32)))
   ORDER BY plsn LOOP
  IF (r.flags & 1)=1 THEN saw_data:=true;CONTINUE; END IF;
  IF (r.descriptor->>'partition_lsn')::bigint IS DISTINCT FROM r.plsn
     OR (r.descriptor->>'info')::integer IS DISTINCT FROM r.info
     OR (r.descriptor->>'flags')::integer IS DISTINCT FROM r.flags
     OR (r.descriptor->>'rmid')::integer IS DISTINCT FROM 1
     OR r.descriptor->>'orig_lsn' IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native branch descriptor header is incomplete';
  END IF;
  data:=decode(r.record_hex,'hex');
  IF r.flags=8 THEN
   SELECT * INTO d FROM partdist.partwal_read_dtx_record_required(p_oid,r.plsn,r.info,r.flags,data);
   IF d.kind<>1 OR d.dtxid IS DISTINCT FROM p_dtxid OR d.coord_gsid IS DISTINCT FROM p_coord THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native writer PREPARE belongs to another logical branch';
   END IF;
   prepared:=true;
  ELSIF (r.info & 112)=16 THEN
   IF NOT prepared THEN RETURN false; END IF;
   identity:=partdist.prepared_marker_identity(data);
   IF identity IS NULL THEN
    candidate_sts:=partdist.readonly_marker_start(data);
    IF candidate_sts IS NULL OR saw_data THEN RETURN false; END IF;
    identity:=jsonb_build_object('sxid',0,'start_ts',candidate_sts);
   END IF;
   IF sxid IS NOT NULL AND (sxid<>(identity->>'sxid')::bigint OR sts<>(identity->>'start_ts')::bigint) THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native PREPARE has conflicting shard identities';
   END IF;
   sxid:=(identity->>'sxid')::bigint; sts:=(identity->>'start_ts')::bigint;
  ELSE
   IF sxid IS NULL THEN CONTINUE; END IF;
   IF p_verdict=1 AND (r.info & 112)=32 AND (partdist.marker_branch_matches(data,sxid,sts,0) OR (sxid=0 AND partdist.readonly_marker_matches(data,sts,0))) THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native branch ABORT conflicts with its canonical COMMIT';
   END IF;
   IF NOT (partdist.marker_branch_matches(data,sxid,sts,p_cts)
       OR (sxid=0 AND partdist.readonly_marker_matches(data,sts,p_cts))) THEN CONTINUE; END IF;
   IF (r.info & 112)<>(CASE p_verdict WHEN 1 THEN 0 ELSE 32 END) THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native branch terminal conflicts with its canonical decision';
   END IF;
   found_terminal:=true;
  END IF;
  IF partdist.pg_raft_verify_committed_parwal(p_oid,r.plsn,
      (r.descriptor->>'orig_lsn')::pg_lsn,1,r.info,r.flags,p_transport,data) IS DISTINCT FROM r.plsn THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native branch ParWAL differs from its committed descriptor';
  END IF;
 END LOOP;
 IF NOT found_terminal OR (sxid=0 AND saw_data) THEN RETURN false; END IF;
 IF sxid=0 THEN RETURN true; END IF;
 -- These are already fsynced verdict slots. Native PG PREPARE is itself the
 -- original writer's durable heap/WAL proof. This check does not substitute
 -- for follower replay: pending delivery must finish its own replay proof
 -- before removing the pending branch, and the outer verifier checks that.
 RETURN partdist.native_clog_verdict_sync(p_oid,sxid,p_dtxid,p_transport,sts,p_verdict=1,p_cts);
END $fn$;
REVOKE ALL ON FUNCTION partdist.native_branch_verdict_verified(oid,bigint,bigint,bigint,integer,bigint) FROM PUBLIC;

-- Read only the current native finish verifier's original GXACT context.
-- Outside that scope this returns NULL, never a transferable authorization.
CREATE OR REPLACE FUNCTION partdist.native_prepared_finish_verdict(text,boolean)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_native_prepared_finish_verdict';
REVOKE ALL ON FUNCTION partdist.native_prepared_finish_verdict(text,boolean) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.native_prepared_verdict_verified(
 p_gid text,p_origin bigint,p_committed boolean)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE components text[]; tx bigint; coord bigint; native_xid bigint; transport bigint;
 registration record; v integer; cts bigint; group_id bigint; local_partition oid;
 proof jsonb; branch jsonb; shards bigint[]; original_transport bigint;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='native prepared recovery requires superuser';
 END IF;
 components:=regexp_match(p_gid,'^shardpg_fc_([1-9][0-9]*)_([1-9][0-9]*)_([1-9][0-9]*)$');
 IF components IS NULL OR p_committed IS NULL OR p_origin IS NULL OR p_origin NOT BETWEEN 1 AND 2147483647 THEN RETURN false; END IF;
 tx:=components[1]::bigint;coord:=components[2]::bigint;
 proof:=partdist.native_prepared_finish_verdict(p_gid,p_committed);
 IF proof IS NULL AND (partdist.dtx_driver_protocol_status()->>'native_prepared_finish_ready')::boolean THEN
  RAISE LOG 'native prepared finish pending: gid=% stage=original_native_finish_scope',p_gid;
  RETURN false;
 END IF;
 IF proof->>'protocol'='sealed' THEN
  branch:=proof->'manifest'->'participants'->((proof->>'branch_index')::integer);
  IF branch->>'gid' IS DISTINCT FROM p_gid OR branch->>'node' IS DISTINCT FROM p_origin::text
     OR proof->'native'->>'gid' IS DISTINCT FROM p_gid
     OR proof->'manifest'->>'gxid' IS DISTINCT FROM tx::text
     OR proof->'manifest'->>'coordinator_group' IS DISTINCT FROM coord::text THEN RETURN false; END IF;
  native_xid:=mod((proof->'native'->>'full_xid')::numeric,4294967296)::bigint;
  SELECT coalesce(array_agg(value::text::bigint ORDER BY ordinality),'{}'::bigint[]) INTO shards
   FROM jsonb_array_elements(branch->'shards') WITH ORDINALITY;
  v:=(proof->'verified_final'->>'verdict')::integer;cts:=(proof->'verified_final'->>'commit_ts')::bigint;
 ELSE
  SELECT transaction::text::bigint INTO native_xid FROM pg_prepared_xacts
   WHERE gid=p_gid AND database=current_database();
  SELECT * INTO registration FROM partdist.dtx_participant WHERE gid=p_gid;
  IF NOT FOUND OR registration.dtxid<>tx OR registration.coord_gsid IS DISTINCT FROM coord
     OR registration.gsids IS NULL THEN RETURN false; END IF;
  shards:=registration.gsids;
  SELECT verdict,commit_ts INTO v,cts FROM partdist.dtx_peek(coord,tx);
  IF v IS NULL OR v=0 THEN SELECT verdict,commit_ts INTO v,cts FROM partdist.dtx_inquire(coord,tx); END IF;
 END IF;
 IF native_xid IS NULL OR native_xid<3 OR partdist.dtx_pending_exists(tx) THEN
  RAISE LOG 'native prepared finish pending: gid=% stage=native_identity_or_pending_delivery native_xid=%',p_gid,native_xid;
  RETURN false;
 END IF;
 IF v IS DISTINCT FROM (CASE WHEN p_committed THEN 1 ELSE 2 END)
    OR cts IS NULL OR (p_committed AND cts<=0) OR (NOT p_committed AND cts<>0) THEN
  RAISE LOG 'native prepared finish pending: gid=% stage=canonical_decision requested_commit=% verdict=% commit_ts=%',p_gid,p_committed,v,cts;
  RETURN false;
 END IF;
 FOREACH group_id IN ARRAY shards LOOP
  transport:=partdist.native_branch_physical_transport(group_id,tx,coord,native_xid::numeric);
  IF original_transport IS NOT NULL AND original_transport<>transport THEN RETURN false; END IF;
  original_transport:=transport;
  SELECT local_oid INTO local_partition FROM partdist.shard_identity WHERE global_shard_id=group_id;
  IF local_partition IS NULL THEN RETURN false; END IF;
  IF NOT partdist.native_branch_verdict_verified(local_partition,tx,coord,transport,v,cts) THEN
   IF NOT partdist.finish_readonly_branch(group_id,tx,coord,transport,v,cts) THEN
    RAISE LOG 'native prepared finish pending: gid=% stage=original_readonly_terminal group=% transport=%',p_gid,group_id,transport;
    RETURN false;
   END IF;
   IF NOT partdist.native_branch_verdict_verified(local_partition,tx,coord,transport,v,cts) THEN
    RAISE LOG 'native prepared finish pending: gid=% stage=local_terminal_verification group=% transport=%',p_gid,group_id,transport;
    RETURN false;
   END IF;
  END IF;
 END LOOP;
 -- Legacy empty sets require their original registration. A sealed branch's
 -- complete native manifest and checked final replace that SQL authority.
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.native_prepared_verdict_verified(text,bigint,boolean) FROM PUBLIC;
