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

CREATE OR REPLACE FUNCTION partdist.repair_branch_terminal_checked(
 p_group bigint,p_sxid bigint,p_sts bigint,p_tx bigint,p_coord bigint,p_transport bigint)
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
 IF (p_tx IS NOT NULL OR p_coord IS NOT NULL OR p_transport IS NOT NULL)
    AND (decision.dtxid IS DISTINCT FROM p_tx OR decision.coord_gsid IS DISTINCT FROM p_coord
         OR decision.transport_gxid IS DISTINCT FROM p_transport) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original branch differs from the requesting participant';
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
REVOKE ALL ON FUNCTION partdist.repair_branch_terminal_checked(bigint,bigint,bigint,bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.repair_branch_terminal(
 p_group bigint,p_sxid bigint,p_sts bigint)
RETURNS jsonb LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
 SELECT partdist.repair_branch_terminal_checked(p_group,p_sxid,p_sts,NULL,NULL,NULL)
$fn$;
REVOKE ALL ON FUNCTION partdist.repair_branch_terminal(bigint,bigint,bigint) FROM PUBLIC;

-- Reconstruct only the registered former writer's branch on the recovered
-- leader. Its original coordinator supplies the verdict and timestamp.
CREATE OR REPLACE FUNCTION partdist.repair_moved_branch_identity(
 p_identity jsonb,p_group bigint,p_sxid bigint,p_sts bigint,
 p_tx bigint,p_coord bigint,p_transport bigint)
RETURNS boolean LANGUAGE plpgsql STRICT VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE own jsonb; result jsonb;
BEGIN
 IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='participant recovery requires superuser';
 END IF;
 own:=partdist.pg_raft_node_identity_status();
 IF jsonb_typeof(p_identity) IS DISTINCT FROM 'object' OR own->>'state' IS DISTINCT FROM 'active'
    OR NOT(p_identity ?& ARRAY['cluster_uuid','node_id','system_identifier','incarnation'])
    OR (SELECT count(*) FROM jsonb_object_keys(p_identity))<>4 OR NOT(own @> p_identity) THEN
  RETURN false;
 END IF;
 result:=partdist.repair_branch_terminal_checked(p_group,p_sxid,p_sts,p_tx,p_coord,p_transport);
 RETURN result->>'state' IN ('original_terminal_replicated','original_terminal_already_verified');
END $fn$;
REVOKE ALL ON FUNCTION partdist.repair_moved_branch_identity(jsonb,bigint,bigint,bigint,bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.moved_branch_terminal_rpc(text,integer,jsonb,bigint,bigint,bigint,bigint,bigint,bigint)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_moved_branch_terminal_rpc';
REVOKE ALL ON FUNCTION partdist.moved_branch_terminal_rpc(text,integer,jsonb,bigint,bigint,bigint,bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.request_moved_branch_terminal(
 p_oid oid,p_sxid bigint,p_sts bigint,p_tx bigint,p_coord bigint,p_transport bigint)
RETURNS boolean LANGUAGE plpgsql STRICT VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE g bigint; member jsonb; leader integer; registered jsonb; identity jsonb; receipt boolean;
BEGIN
 IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='participant recovery requires superuser';
 END IF;
 SELECT si.global_shard_id INTO g FROM partdist.shard_identity si WHERE si.local_oid=p_oid;
 IF g IS NULL THEN RETURN false; END IF;
 member:=partdist.pg_raft_membership_status(g);
 leader:=(member->>'leader_node')::integer;
 IF member->>'role' IS DISTINCT FROM 'follower' OR member->>'phase' IS DISTINCT FROM 'stable'
    OR coalesce(leader,0)<=0 OR leader=current_setting('pg_raft.node_id')::integer THEN RETURN false; END IF;
 registered:=partdist.pg_raft_registered_node_identity(leader);
 IF registered->>'state' IS DISTINCT FROM 'active' OR registered->>'hostname' IS NULL
    OR registered->>'port' IS NULL THEN RETURN false; END IF;
 identity:=jsonb_build_object('cluster_uuid',registered->>'cluster_uuid','node_id',leader,
   'system_identifier',registered->>'system_identifier','incarnation',registered->>'incarnation');
 BEGIN
  receipt:=partdist.moved_branch_terminal_rpc(registered->>'hostname',(registered->>'port')::integer,
    identity,g,p_sxid,p_sts,p_tx,p_coord,p_transport);
 EXCEPTION WHEN connection_exception OR lock_not_available OR object_not_in_prerequisite_state THEN
  RAISE DEBUG 'participant terminal request for group %, transaction % remains pending (%): %',g,p_tx,SQLSTATE,SQLERRM;
  RETURN false;
 END;
 RETURN receipt;
END $fn$;
REVOKE ALL ON FUNCTION partdist.request_moved_branch_terminal(oid,bigint,bigint,bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.restore_directed_baseline_commit(bigint,bigint,bigint)
RETURNS bigint AS '$libdir/pg_partdist','partdist_restore_directed_baseline_commit'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.restore_directed_baseline_commit(bigint,bigint,bigint) FROM PUBLIC;
