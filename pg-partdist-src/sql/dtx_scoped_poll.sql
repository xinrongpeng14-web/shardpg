-- Scoped autonomous vote polling; install with matching C library.
CREATE OR REPLACE FUNCTION partdist.dtx_wait_votes(bigint,integer) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_wait_votes' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_coordinate(p_xid bigint)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE plan jsonb; coord bigint; shards bigint[]; votes text; cts bigint;
        started timestamptz:=clock_timestamp(); timeout_ms integer;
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
    timeout_ms:=greatest(0,timeout_ms-ceil(extract(epoch FROM clock_timestamp()-started)*1000)::integer);
    votes:=CASE WHEN timeout_ms>0 THEN partdist.dtx_wait_votes(p_xid,timeout_ms) ELSE 'TIMEOUT' END;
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
REVOKE ALL ON FUNCTION partdist.dtx_wait_votes(bigint,integer),partdist.dtx_coordinate(bigint) FROM PUBLIC;
