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

-- Retry positive canonical delivery and clean registration owned by a former coordinator.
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
    IF to_regprocedure('partdist.dtx_dispatch_driver_terminals()') IS NOT NULL THEN
        delivered:=delivered+partdist.dtx_dispatch_driver_terminals();
    END IF;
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
REVOKE ALL ON FUNCTION partdist.dtx_dispatch() FROM PUBLIC;
