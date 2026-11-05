-- Delivery tables are disposable projections, including caches left by older
-- peer-inquiry implementations. Only RDL-bound committed outcomes authorize
-- rebuilding them. Never let an old replay cursor turn a synthetic SQL row
-- into a decision, and never discard a newer apply row above this bound.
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
