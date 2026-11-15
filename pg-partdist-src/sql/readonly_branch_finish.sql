-- A no-write branch still has a quorum PREPARE vote. Complete its physical
-- parent on the current leader, preserving the original writer/STS/CTS.
CREATE OR REPLACE FUNCTION partdist.readonly_branch_prepare(
 p_oid oid,p_tx bigint,p_coord bigint,p_transport bigint)
RETURNS bytea LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE g bigint; upto bigint; r record; d record; data bytea; marker bytea; prepared boolean:=false;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='read-only branch recovery requires superuser';
 END IF;
 SELECT global_shard_id INTO g FROM partdist.shard_identity WHERE local_oid=p_oid;
 IF g IS NULL THEN RETURN NULL; END IF;
 upto:=partdist.pg_raft_group_committed_plsn(g);
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_writer_records(g,0,upto,p_transport)
    WHERE (descriptor->>'gxid')::bigint=p_transport ORDER BY plsn LOOP
  IF (r.flags & 1)=1 THEN RETURN NULL; END IF;
  IF NOT ((r.flags=8 AND r.info=1) OR (r.flags=2 AND (r.info & 112)=16)) THEN CONTINUE; END IF;
  data:=decode(r.record_hex,'hex');
  IF r.flags=8 THEN
   SELECT * INTO d FROM partdist.partwal_read_dtx_record_required(p_oid,r.plsn,r.info,r.flags,data);
   IF d.dtxid IS DISTINCT FROM p_tx OR d.coord_gsid IS DISTINCT FROM p_coord THEN RETURN NULL; END IF;
   prepared:=true;
  ELSE
   IF NOT prepared OR partdist.readonly_marker_start(data) IS NULL THEN RETURN NULL; END IF;
   IF marker IS NOT NULL AND marker<>data THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='read-only branch has conflicting PREPARE markers';
   END IF;
   marker:=data;
  END IF;
  IF partdist.pg_raft_verify_committed_parwal(p_oid,r.plsn,
      (r.descriptor->>'orig_lsn')::pg_lsn,1,r.info,r.flags,p_transport,data) IS DISTINCT FROM r.plsn THEN RETURN NULL; END IF;
 END LOOP;
 RETURN marker;
END $fn$;
REVOKE ALL ON FUNCTION partdist.readonly_branch_prepare(oid,bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.finish_readonly_branch_identity(
 p_identity jsonb,p_group bigint,p_tx bigint,p_coord bigint,p_transport bigint,p_verdict integer,p_cts bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE own jsonb; member jsonb; local_partition oid; marker bytea; v integer; cts bigint;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='read-only branch recovery requires superuser';
 END IF;
 own:=partdist.pg_raft_node_identity_status();
 IF p_identity IS NULL OR jsonb_typeof(p_identity) IS DISTINCT FROM 'object'
    OR NOT(p_identity ?& ARRAY['cluster_uuid','node_id','system_identifier','incarnation'])
    OR (SELECT count(*) FROM jsonb_object_keys(p_identity))<>4
    OR own->>'state' IS DISTINCT FROM 'active' OR NOT(own @> p_identity) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='read-only completion endpoint identity differs from committed registration';
 END IF;
 member:=partdist.pg_raft_membership_status(p_group);
 IF member->>'role' IS DISTINCT FROM 'leader' THEN RETURN false; END IF;
 SELECT local_oid INTO local_partition FROM partdist.shard_identity WHERE global_shard_id=p_group;
 IF local_partition IS NULL THEN RETURN false; END IF;
 -- Settle a prior captured marker after reply loss before considering a new
 -- append. This uses ordinary exact-byte Raft quorum confirmation.
 PERFORM partdist.confirm_existing_parwal(local_partition);
 SELECT verdict,commit_ts INTO v,cts FROM partdist.dtx_peek(p_coord,p_tx);
 IF v IS NULL OR v=0 THEN SELECT verdict,commit_ts INTO v,cts FROM partdist.dtx_inquire(p_coord,p_tx); END IF;
 IF v IS DISTINCT FROM p_verdict OR cts IS DISTINCT FROM p_cts THEN RETURN false; END IF;
 IF partdist.native_branch_verdict_verified(local_partition,p_tx,p_coord,p_transport,v,cts) THEN RETURN true; END IF;
 marker:=partdist.readonly_branch_prepare(local_partition,p_tx,p_coord,p_transport);
 IF marker IS NULL THEN RETURN false; END IF;
 PERFORM partdist.append_readonly_terminal(local_partition,p_transport,marker,cts,v=1);
 RETURN partdist.native_branch_verdict_verified(local_partition,p_tx,p_coord,p_transport,v,cts);
END $fn$;
REVOKE ALL ON FUNCTION partdist.finish_readonly_branch_identity(jsonb,bigint,bigint,bigint,bigint,integer,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.finish_readonly_branch(
 p_group bigint,p_tx bigint,p_coord bigint,p_transport bigint,p_verdict integer,p_cts bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE member jsonb; registered jsonb; expected jsonb; leader integer; reply text;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='read-only branch recovery requires superuser';
 END IF;
 member:=partdist.pg_raft_membership_status(p_group);
 leader:=(member->>'leader_node')::integer;
 IF coalesce(leader,0)<=0 THEN RETURN false; END IF;
 registered:=partdist.pg_raft_registered_node_identity(leader);
 IF registered->>'state' IS DISTINCT FROM 'active' OR registered->>'hostname' IS NULL
    OR registered->>'port' IS NULL THEN RETURN false; END IF;
 expected:=jsonb_build_object('cluster_uuid',registered->>'cluster_uuid','node_id',leader,
    'system_identifier',registered->>'system_identifier','incarnation',registered->>'incarnation');
 IF leader=current_setting('pg_raft.node_id')::integer THEN
  RETURN partdist.finish_readonly_branch_identity(expected,p_group,p_tx,p_coord,p_transport,p_verdict,p_cts);
 END IF;
 reply:=partdist.dtx_rpc(registered->>'hostname',(registered->>'port')::integer,
    format('SELECT partdist.finish_readonly_branch_identity(%L::jsonb,%s,%s,%s,%s,%s,%s)',
      expected,p_group,p_tx,p_coord,p_transport,p_verdict,p_cts));
 RETURN reply='t';
END $fn$;
REVOKE ALL ON FUNCTION partdist.finish_readonly_branch(bigint,bigint,bigint,bigint,integer,bigint) FROM PUBLIC;
