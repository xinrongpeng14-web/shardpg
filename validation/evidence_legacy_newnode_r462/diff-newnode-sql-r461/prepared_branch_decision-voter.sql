CREATE OR REPLACE FUNCTION partdist.prepared_branch_decision(p_oid oid, p_sxid bigint, p_sts bigint)
 RETURNS TABLE(dtxid bigint, coord_gsid bigint, transport_gxid bigint, verdict integer, commit_ts bigint)
 LANGUAGE plpgsql
 SET search_path TO 'pg_catalog', 'partdist'
AS $function$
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
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_records(g,0,upto)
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
   IF partdist.partwal_verify_and_sync_record(p_oid,(prep->>'plsn')::bigint,
       (prep->'descriptor'->>'orig_lsn')::pg_lsn,1,1,8,transport,
       decode(prep->>'record_hex','hex')) IS DISTINCT FROM (prep->>'plsn')::bigint THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared branch ParWAL did not match committed history';
   END IF;
   IF partdist.partwal_verify_and_sync_record(p_oid,r.plsn,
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
END $function$
