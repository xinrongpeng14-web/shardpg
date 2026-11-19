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
-- Native history, not dtx_driver_state, authorizes visibility and delivery.
-- A row without decided_plsn is a sealed-but-undecided transaction; neither
-- an absent row nor an untimestamped COMMIT choice grants visibility.
CREATE OR REPLACE FUNCTION partdist.dtx_driver_outcome_committed(p_coord bigint,p_xid bigint)
RETURNS TABLE(request_uuid uuid,verdict integer,commit_ts bigint,participants bigint[],
 chosen_plsn bigint,decided_plsn bigint)
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $driver$
DECLARE inspection jsonb; state jsonb; manifest jsonb; terminal jsonb; bound bigint;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='native driver outcome requires the internal administrator';
 END IF;
 inspection:=partdist.pg_raft_dtx_driver_history(p_coord,p_xid);
 IF inspection IS NULL THEN RETURN; END IF;
 state:=inspection->'driver_state';
 IF inspection->>'coordinator' IS DISTINCT FROM p_coord::text
    OR inspection->>'gxid' IS DISTINCT FROM p_xid::text
    OR inspection->>'legacy_outcome' IS DISTINCT FROM 'false'
    OR jsonb_typeof(state) IS DISTINCT FROM 'object' THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native driver outcome has inconsistent original history';
 END IF;
 bound:=(inspection->>'committed_plsn')::bigint;
 manifest:=partdist.dtx_driver_wire_decode(decode(state->>'manifest_frame','hex'));
 IF manifest IS DISTINCT FROM state->'manifest' OR manifest->>'kind' IS DISTINCT FROM '7'
    OR manifest->>'gxid' IS DISTINCT FROM p_xid::text
    OR manifest->>'coordinator_group' IS DISTINCT FROM p_coord::text
    OR coalesce(bound,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native driver outcome lost its complete committed manifest';
 END IF;
 request_uuid:=(manifest->>'request_uuid')::uuid;
 SELECT array_agg(DISTINCT shard::bigint ORDER BY shard::bigint) INTO participants
  FROM jsonb_array_elements(manifest->'participants') b
  CROSS JOIN LATERAL jsonb_array_elements_text(b->'shards') shard;
 IF coalesce(cardinality(participants),0)=0 OR NOT p_coord=ANY(participants) THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native driver outcome lost its original coordinator shard';
 END IF;
 chosen_plsn:=coalesce((state->'choice'->>'plsn')::bigint,0);
 decided_plsn:=coalesce((state->'terminal'->>'plsn')::bigint,0);
 IF chosen_plsn<0 OR chosen_plsn>bound OR decided_plsn<0 OR decided_plsn>bound THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native driver outcome exceeds its committed prefix';
 END IF;
 verdict:=CASE WHEN chosen_plsn>0 THEN 1 ELSE NULL END;commit_ts:=0;
 IF decided_plsn>0 THEN
  terminal:=partdist.dtx_driver_wire_decode(decode(state->'terminal'->>'frame','hex'));
  verdict:=(terminal->>'verdict')::integer;commit_ts:=(terminal->>'commit_ts')::bigint;
  IF terminal->>'kind' IS DISTINCT FROM '10' OR terminal->>'seal' IS DISTINCT FROM manifest->>'digest'
     OR terminal->>'gxid' IS DISTINCT FROM p_xid::text
     OR terminal->>'coordinator_group' IS DISTINCT FROM p_coord::text
     OR verdict NOT IN (1,2) OR (verdict=1 AND (commit_ts<=0 OR chosen_plsn=0))
     OR (verdict=2 AND (commit_ts<>0 OR chosen_plsn<>0)) THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native driver final contradicts its original committed choice';
  END IF;
 END IF;
 RETURN NEXT;
END $driver$;
REVOKE ALL ON FUNCTION partdist.dtx_driver_outcome_committed(bigint,bigint) FROM PUBLIC;

-- The original Raft prefix is also the outbox. Projection rows locate work
-- only; each attempt re-reads native history before choosing a timestamp or
-- delivering a final. Pre-choice transactions are never presumed aborted.
CREATE OR REPLACE FUNCTION partdist.dtx_dispatch_driver_terminals()
RETURNS integer LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $driver$
DECLARE locator record; canonical record; delivery record; cursor_id bigint;
 original_request uuid; reply text; delivered integer:=0; completed boolean;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='native driver dispatch requires the internal administrator';
 END IF;
 IF NOT pg_try_advisory_xact_lock(1936745540,2) THEN RETURN 0; END IF;
 SELECT last_driver_id INTO STRICT cursor_id FROM partdist.dtx_dispatch_cursor WHERE singleton;
 FOR locator IN
  SELECT s.coord_gsid,s.gxid FROM partdist.dtx_driver_state s
  JOIN partdist.pg_raft_group_status() g ON g.group_id=s.coord_gsid AND g.state='leader'
  LEFT JOIN partdist.dtx_dispatch_retry retry ON retry.dtxid=s.gxid
  WHERE (jsonb_typeof(s.state->'choice')='object' OR jsonb_typeof(s.state->'terminal')='object')
   AND (s.state->'terminal'='null'::jsonb OR retry.dtxid IS NULL OR retry.coord_gsid<>s.coord_gsid
        OR retry.decided_plsn IS DISTINCT FROM (s.state->'terminal'->>'plsn')::bigint
        OR retry.next_attempt<=clock_timestamp())
  ORDER BY (s.gxid<=cursor_id),s.gxid LIMIT 1
 LOOP
  UPDATE partdist.dtx_dispatch_cursor SET last_driver_id=locator.gxid WHERE singleton;
  BEGIN
   SELECT * INTO STRICT canonical FROM partdist.dtx_driver_outcome_committed(locator.coord_gsid,locator.gxid);
   IF canonical.decided_plsn=0 AND canonical.chosen_plsn>0 THEN
    original_request:=canonical.request_uuid;
    -- Independent native request; kind 9 was committed before requesting
    -- a timestamp. Lost replies retain that choice and the original UUID.
    PERFORM partdist.dtx_self(format('SELECT partdist.pg_raft_dtx_driver_final(%s,%s,1,%L::uuid)',
       locator.coord_gsid,locator.gxid,original_request));
    SELECT * INTO STRICT canonical FROM partdist.dtx_driver_outcome_committed(locator.coord_gsid,locator.gxid);
    IF canonical.request_uuid IS DISTINCT FROM original_request THEN
     RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native driver retry changed its original request';
    END IF;
   END IF;
   IF canonical.decided_plsn=0 THEN CONTINUE; END IF;
   SELECT * INTO STRICT delivery FROM partdist.dtx_deliver_terminal(
      locator.gxid,locator.coord_gsid,canonical.verdict,canonical.commit_ts);
   completed:=delivery.complete;delivered:=delivered+delivery.delivered;
   IF completed THEN
    reply:=partdist.dtx_tso_rpc(format(
      'WITH removed AS (DELETE FROM partdist.dtx_route WHERE gxid=%s AND coord_gsid=%s RETURNING 1) SELECT true',
      locator.gxid,locator.coord_gsid));
    IF reply IS DISTINCT FROM 't' THEN
     RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='native driver route cleanup outcome is unknown';
    END IF;
    DELETE FROM partdist.dtx_coord_branch WHERE dtxid=locator.gxid;
    DELETE FROM partdist.dtx_coord_tx WHERE dtxid=locator.gxid;
   END IF;
   -- This is a retry hint, never an acknowledgement or a cleanup authority.
   -- Keep the immutable native final and periodically revisit late PREPAREs.
   INSERT INTO partdist.dtx_dispatch_retry(dtxid,coord_gsid,decided_plsn,next_attempt)
    VALUES(locator.gxid,locator.coord_gsid,canonical.decided_plsn,
       clock_timestamp()+CASE WHEN completed THEN interval '60 seconds' ELSE interval '1 second' END)
    ON CONFLICT(dtxid) DO UPDATE SET coord_gsid=EXCLUDED.coord_gsid,
       decided_plsn=EXCLUDED.decided_plsn,next_attempt=EXCLUDED.next_attempt;
  EXCEPTION WHEN OTHERS THEN
   RAISE LOG 'VACU native transaction % on coordinator % awaits dispatch retry (SQLSTATE %): %',
      locator.gxid,locator.coord_gsid,SQLSTATE,SQLERRM;
  END;
 END LOOP;
 RETURN delivered;
END $driver$;
REVOKE ALL ON FUNCTION partdist.dtx_dispatch_driver_terminals() FROM PUBLIC;
