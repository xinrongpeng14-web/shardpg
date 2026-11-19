-- Recovery of an already decided physical branch whose historical terminal
-- used the logical transaction id instead of the original native writer.
-- Append the exact terminal through normal Raft quorum; never edit history.
CREATE OR REPLACE FUNCTION partdist.dtx_assert_standalone_recovery() RETURNS void
AS '$libdir/pg_partdist','partdist_dtx_assert_standalone_recovery'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.dtx_assert_standalone_recovery() FROM PUBLIC;

-- The group overload also owns the recovery lock through terminal lookup,
-- normal quorum append and final verification. It grants no business bypass.
CREATE OR REPLACE FUNCTION partdist.dtx_assert_standalone_recovery(bigint) RETURNS void
AS '$libdir/pg_partdist','partdist_dtx_assert_standalone_recovery'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.dtx_assert_standalone_recovery(bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.repair_branch_terminal(
 p_group bigint,p_sxid bigint,p_sts bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE member jsonb; local_partition oid; decision record; repaired boolean:=false;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='physical branch recovery requires superuser';
 END IF;
 IF coalesce(p_group,0)<=0 OR coalesce(p_sxid,0)<3 OR p_sxid>4294967295 OR coalesce(p_sts,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='physical branch recovery requires its original group, shard xid and TSO start timestamp';
 END IF;
 PERFORM partdist.dtx_assert_standalone_recovery(p_group);
 member:=partdist.pg_raft_membership_status(p_group);
 IF member->>'role' IS DISTINCT FROM 'leader' OR member->>'phase' IS DISTINCT FROM 'stable'
    OR partdist.pg_raft_group_service_ready(p_group) IS DISTINCT FROM true THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='physical branch recovery requires the current recovered data-group leader';
 END IF;
 SELECT local_oid INTO STRICT local_partition FROM partdist.shard_identity WHERE global_shard_id=p_group;
 -- Quorum-confirm an earlier captured attempt before considering another
 -- append. A response lost after durable commit becomes an idempotent lookup.
 PERFORM partdist.confirm_existing_parwal(local_partition);
 SELECT * INTO decision FROM partdist.prepared_branch_decision(local_partition,p_sxid,p_sts);
 IF NOT FOUND OR decision.transport_gxid IS NULL OR decision.transport_gxid<=0
    OR decision.verdict IS NULL OR decision.verdict NOT IN (1,2) OR decision.commit_ts IS NULL
    OR (decision.verdict=1 AND decision.commit_ts<=0) OR (decision.verdict=2 AND decision.commit_ts<>0) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original PREPARE has no independently verified terminal VACU decision';
 END IF;
 IF NOT partdist.native_branch_verdict_verified(local_partition,decision.dtxid,decision.coord_gsid,
           decision.transport_gxid,decision.verdict,decision.commit_ts) THEN
  IF partdist.shard_verdict_apply(local_partition,p_sxid,decision.transport_gxid,
           decision.verdict=1,decision.commit_ts) IS DISTINCT FROM true THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original physical terminal could not be quorum-confirmed',
    HINT='Preserve the same branch identity and retry after recovery; do not repeat business writes.';
  END IF;
  repaired:=true;
 END IF;
 IF partdist.native_branch_verdict_verified(local_partition,decision.dtxid,decision.coord_gsid,
        decision.transport_gxid,decision.verdict,decision.commit_ts) IS DISTINCT FROM true THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='physical terminal recovery outcome is not yet verified',
   HINT='The append may already be durable. Retry this same branch recovery request.';
 END IF;
 RETURN jsonb_build_object('state',CASE WHEN repaired THEN 'original_terminal_replicated' ELSE 'original_terminal_already_verified' END,
  'group_id',p_group,'shard_xid',p_sxid,'start_ts',p_sts,'dtxid',decision.dtxid,
  'coord_gsid',decision.coord_gsid,'physical_writer',decision.transport_gxid,
  'verdict',decision.verdict,'commit_ts',decision.commit_ts,
  'warning_retained',true,'source_cleanup_allowed',false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.repair_branch_terminal(bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.restore_directed_baseline_commit(bigint,bigint,bigint)
RETURNS bigint AS '$libdir/pg_partdist','partdist_restore_directed_baseline_commit'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.restore_directed_baseline_commit(bigint,bigint,bigint) FROM PUBLIC;
