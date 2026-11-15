-- Upgrade compatibility for an old reply-loss retry: retain the earliest
-- terminal authority and all original bytes. A later empty ABORT is redundant,
-- never permission to replace a COMMIT, its timestamp or its participant set.
CREATE OR REPLACE FUNCTION partdist.dtx_duplicate_terminal_verified(
 p_group bigint,p_oid oid,p_plsn bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE cur_record record; old_record record; cur_decision record; old_decision record;
 projection partdist.dtx_decision;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='decision replay verification requires superuser';
 END IF;
 IF coalesce(p_plsn,0)<=0 OR NOT EXISTS(SELECT FROM partdist.shard_identity
    WHERE global_shard_id=p_group AND local_oid=p_oid) THEN RETURN false; END IF;
 SELECT * INTO cur_record FROM partdist.pg_raft_group_committed_records(p_group,p_plsn-1,p_plsn);
 IF NOT FOUND OR cur_record.flags<>8 OR cur_record.info<>2 THEN RETURN false; END IF;
 SELECT * INTO cur_decision FROM partdist.partwal_read_dtx_record_required(
    p_oid,p_plsn,2,8,decode(cur_record.record_hex,'hex'));
 SELECT * INTO projection FROM partdist.dtx_decision WHERE dtxid=cur_decision.dtxid;
 IF NOT FOUND OR projection.coord_gsid<>p_group OR cur_decision.coord_gsid<>p_group
    OR projection.decided_plsn<=0 OR projection.decided_plsn>=p_plsn
    OR projection.verdict<>cur_decision.verdict OR projection.commit_ts<>cur_decision.commit_ts
    OR (projection.participants IS DISTINCT FROM cur_decision.participants AND NOT (
        projection.verdict=2 AND projection.commit_ts=0 AND cur_decision.participants='{}'::bigint[])) THEN
  RETURN false;
 END IF;
 SELECT * INTO old_record FROM partdist.pg_raft_group_committed_records(
    p_group,projection.decided_plsn-1,projection.decided_plsn);
 IF NOT FOUND OR old_record.flags<>8 OR old_record.info<>2 THEN RETURN false; END IF;
 SELECT * INTO old_decision FROM partdist.partwal_read_dtx_record_required(
    p_oid,projection.decided_plsn,2,8,decode(old_record.record_hex,'hex'));
 IF old_decision.dtxid<>projection.dtxid OR old_decision.coord_gsid<>p_group
    OR old_decision.verdict<>projection.verdict OR old_decision.commit_ts<>projection.commit_ts
    OR old_decision.participants IS DISTINCT FROM projection.participants THEN RETURN false; END IF;
 -- Both records' complete headers/bodies must still be present and durable.
 IF partdist.pg_raft_verify_committed_parwal(p_oid,p_plsn,
     (cur_record.descriptor->>'orig_lsn')::pg_lsn,1,2,8,
     (cur_record.descriptor->>'gxid')::bigint,decode(cur_record.record_hex,'hex')) IS DISTINCT FROM p_plsn
    OR partdist.pg_raft_verify_committed_parwal(p_oid,projection.decided_plsn,
     (old_record.descriptor->>'orig_lsn')::pg_lsn,1,2,8,
     (old_record.descriptor->>'gxid')::bigint,decode(old_record.record_hex,'hex')) IS DISTINCT FROM projection.decided_plsn THEN
  RETURN false;
 END IF;
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.dtx_duplicate_terminal_verified(bigint,oid,bigint) FROM PUBLIC;
