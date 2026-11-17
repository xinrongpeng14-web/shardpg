-- No SQL registration/vote row supplies a preparation receipt. Every byte
-- below is read from the original committed native RDL and exact ParWAL.
CREATE OR REPLACE FUNCTION partdist.native_clog_prepare_sync(oid,bigint,bigint,bigint)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','pg_partdist_native_clog_prepare_sync';
REVOKE ALL ON FUNCTION partdist.native_clog_prepare_sync(oid,bigint,bigint,bigint) FROM PUBLIC;

-- Locate the ORIGINAL physical writer by its retained logical PREPARE and
-- native XID, never by the current Raft node number or Citus configuration.
-- This is only a locator: callers still verify the complete writer prefix,
-- physical PREPARE, native image/manifest and persistent shard outcome.
CREATE OR REPLACE FUNCTION partdist.native_branch_physical_transport(
 p_group bigint,p_xid bigint,p_coord bigint,p_native_xid numeric)
RETURNS bigint LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $transport$
DECLARE local_oid oid; bound bigint; r record; d record; writer bigint; found_writer bigint;
 native_low bigint;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='physical prepared writer lookup requires the internal administrator';
 END IF;
 IF p_group IS NULL OR p_group<=0 OR p_xid IS NULL OR p_xid<=0 OR p_coord IS NULL OR p_coord<=0
    OR p_native_xid IS NULL OR p_native_xid<3 OR p_native_xid<>trunc(p_native_xid) THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='physical prepared writer lookup requires the complete original transaction identity';
 END IF;
 native_low:=mod(p_native_xid,4294967296)::bigint;
 IF native_low<3 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='physical prepared writer has no normal native transaction id'; END IF;
 SELECT si.local_oid INTO local_oid FROM partdist.shard_identity si WHERE si.global_shard_id=p_group;
 bound:=partdist.pg_raft_group_committed_plsn(p_group);
 IF local_oid IS NULL OR coalesce(bound,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='physical prepared writer has no recovered local committed prefix';
 END IF;
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_prepare_candidates(p_group,0,bound) ORDER BY plsn LOOP
  IF r.flags<>8 OR r.info<>1 THEN CONTINUE; END IF;
  writer:=(r.descriptor->>'gxid')::bigint;
  IF writer IS NULL OR writer<=0 OR (writer & 281474976710655)<>native_low THEN CONTINUE; END IF;
  SELECT * INTO d FROM partdist.partwal_read_dtx_record_required(local_oid,r.plsn,r.info,r.flags,decode(r.record_hex,'hex'));
  IF d.kind IS DISTINCT FROM 1 OR d.dtxid IS DISTINCT FROM p_xid OR d.coord_gsid IS DISTINCT FROM p_coord THEN CONTINUE; END IF;
  IF partdist.pg_raft_verify_committed_parwal(local_oid,r.plsn,
       (r.descriptor->>'orig_lsn')::pg_lsn,(r.descriptor->>'rmid')::integer,
       r.info,r.flags,writer,decode(r.record_hex,'hex')) IS DISTINCT FROM r.plsn THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='original physical prepared writer differs from its exact committed record';
  END IF;
  IF found_writer IS NOT NULL AND found_writer<>writer THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='original native preparation has conflicting physical writer namespaces';
  END IF;
  found_writer:=writer;
 END LOOP;
 IF found_writer IS NULL THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original native preparation has no matching committed physical writer',
   DETAIL=format('group=%s transaction=%s coordinator=%s native_xid=%s',p_group,p_xid,p_coord,p_native_xid),
   HINT='Retain the original native prepared transaction and restore its exact RDL/ParWAL preparation prefix; do not derive a replacement writer from the current node number.';
 END IF;
 RETURN found_writer;
END $transport$;
REVOKE ALL ON FUNCTION partdist.native_branch_physical_transport(bigint,bigint,bigint,numeric) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.native_driver_shard_prepared(
 p_group bigint,p_xid bigint,p_coord bigint,p_transport bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $vote$
DECLARE local_oid oid; bound bigint; r record; d record; descriptor jsonb;
 identity jsonb; sxid bigint; sts bigint; prepared_at bigint; marker_at bigint;
 saw_data boolean:=false; kind integer; native_rmid integer;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='native driver prepare verification requires the internal administrator';
 END IF;
 IF coalesce(p_group,0)<=0 OR coalesce(p_xid,0)<=0 OR coalesce(p_coord,0)<=0 OR coalesce(p_transport,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='native driver prepare requires its complete original writer identity';
 END IF;
 SELECT si.local_oid INTO local_oid FROM partdist.shard_identity si WHERE si.global_shard_id=p_group;
 bound:=partdist.pg_raft_group_committed_plsn(p_group);
 IF local_oid IS NULL OR coalesce(bound,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='driver shard has no recoverable original committed prepare prefix';
 END IF;
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_writer_records(p_group,0,bound,p_transport) ORDER BY plsn LOOP
  descriptor:=r.descriptor;
  IF (descriptor->>'partition_lsn')::bigint IS DISTINCT FROM r.plsn
     OR (descriptor->>'gxid')::bigint IS DISTINCT FROM p_transport
     OR (descriptor->>'info')::integer IS DISTINCT FROM r.info
     OR (descriptor->>'flags')::integer IS DISTINCT FROM r.flags
     OR descriptor->>'orig_lsn' IS NULL OR descriptor->>'rmid' IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver prepare descriptor differs from its original physical writer';
  END IF;
  native_rmid:=(descriptor->>'rmid')::integer;
  -- DATA is verified too: a readable marker cannot attest missing bytes.
  IF partdist.pg_raft_verify_committed_parwal(local_oid,r.plsn,
       (descriptor->>'orig_lsn')::pg_lsn,native_rmid,r.info,r.flags,p_transport,decode(r.record_hex,'hex'))
       IS DISTINCT FROM r.plsn THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver prepare ParWAL differs from its original committed descriptor';
  END IF;
  IF (r.flags & 1)<>0 THEN
   IF marker_at IS NOT NULL THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver wrote data after its physical PREPARE marker';
   END IF;
   saw_data:=true;
  ELSIF r.flags=8 THEN
   SELECT * INTO d FROM partdist.partwal_read_dtx_record_required(local_oid,r.plsn,r.info,r.flags,decode(r.record_hex,'hex'));
   IF d.kind IS DISTINCT FROM 1 OR d.dtxid IS DISTINCT FROM p_xid OR d.coord_gsid IS DISTINCT FROM p_coord THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver writer contains another transaction marker or an already chosen outcome';
   END IF;
   IF marker_at IS NOT NULL THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver logical PREPARE followed its physical preparation';
   END IF;
   prepared_at:=r.plsn;
  ELSIF r.flags=2 THEN
   kind:=r.info & 112;
   IF native_rmid<>1 OR kind<>16 OR prepared_at IS NULL THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver has a terminal or unordered physical transaction marker';
   END IF;
   identity:=partdist.prepared_marker_identity(decode(r.record_hex,'hex'));
   IF identity IS NULL THEN
    sts:=partdist.readonly_marker_start(decode(r.record_hex,'hex'));
    IF sts IS NULL OR saw_data THEN
     RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver physical PREPARE has no complete shard identity';
    END IF;
    identity:=jsonb_build_object('sxid',0,'start_ts',sts);
   END IF;
   IF marker_at IS NOT NULL AND (sxid<>(identity->>'sxid')::bigint OR sts<>(identity->>'start_ts')::bigint) THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver has conflicting physical preparation identities';
   END IF;
   sxid:=(identity->>'sxid')::bigint;sts:=(identity->>'start_ts')::bigint;marker_at:=r.plsn;
  ELSE
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver writer contains an unsupported prepare record';
  END IF;
 END LOOP;
 IF prepared_at IS NULL OR marker_at IS NULL OR sxid IS NULL OR sts IS NULL
    OR (sxid=0 AND saw_data) OR
       (sxid<>0 AND NOT partdist.native_clog_prepare_sync(local_oid,sxid,p_xid,sts)) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='driver data, preparation markers and persistent prepared state do not agree',
   DETAIL=format('group=%s local_oid=%s committed_plsn=%s logical_prepare=%s physical_prepare=%s sxid=%s start_ts=%s',
                  p_group,local_oid,bound,prepared_at,marker_at,sxid,sts);
 END IF;
 RETURN jsonb_build_object('group',p_group,'local_oid',local_oid,'committed_plsn',bound,
   'logical_prepare_plsn',prepared_at,'physical_prepare_plsn',marker_at,'sxid',sxid,'start_ts',sts);
END $vote$;
REVOKE ALL ON FUNCTION partdist.native_driver_shard_prepared(bigint,bigint,bigint,bigint) FROM PUBLIC;

-- Called only on a private identity-bound source connection in an explicit
-- transaction. Its native GXACT stays held while the coordinator writes the
-- exact prepared vote. The original driver seal is produced by the native
-- authorized AtPrepare path; this function cannot register a replacement.
CREATE OR REPLACE FUNCTION partdist.native_prepared_branch_vote_source(p_gid text,p_seal bytea)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $vote$
DECLARE observed jsonb; manifest jsonb; node jsonb; binding jsonb; native jsonb;
 branch jsonb; group_id bigint; receipt jsonb; receipts jsonb:='[]';
 transport bigint; original_xid numeric; protocol jsonb; original_transport bigint;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='participant prepared source requires the internal administrator';
 END IF;
 IF p_gid IS NULL OR p_seal IS NULL OR octet_length(p_seal)<>32 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='prepared branch source requires its original GID and 32-byte seal';
 END IF;
 protocol:=partdist.dtx_driver_protocol_status();
 IF protocol->>'native_prepared_finish_ready' IS DISTINCT FROM 'true'
    OR protocol->>'native_prepared_finish_policy_version' IS DISTINCT FROM '1' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='prepared participant requires its installed native finish verifier',
   HINT='Use matching PostgreSQL 0023/0024 patches and preloaded pg_partdist. A temporary image hold or an optional hook cannot protect this original PREPARE after the receipt is persisted.';
 END IF;
 observed:=partdist.native_prepared_branch_scope_proof(p_gid,p_seal);
 manifest:=observed->'manifest';native:=observed->'native';
 branch:=manifest->'participants'->((observed->>'branch_index')::integer);
 IF jsonb_typeof(branch) IS DISTINCT FROM 'object' THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native prepared source has no unique original participant branch';
 END IF;
 node:=partdist.pg_raft_node_identity_status();binding:=partdist.pg_raft_recovery_database_binding();
 IF node->>'state' IS DISTINCT FROM 'active' OR binding->>'database' IS NULL
    OR node->>'node_id' IS DISTINCT FROM branch->>'node'
    OR node->>'system_identifier' IS DISTINCT FROM native->>'system_identifier'
    OR replace(node->>'incarnation','-','') IS DISTINCT FROM branch->>'incarnation'
    OR replace(node->>'cluster_uuid','-','') IS DISTINCT FROM manifest->>'cluster_uuid'
    OR replace(binding->>'database','-','') IS DISTINCT FROM manifest->>'database_uuid'
    OR native->>'database_oid' IS DISTINCT FROM binding->>'database_oid'
    OR current_setting('fsync')<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='prepared participant source native node or database identity is unavailable or changed';
 END IF;
 IF branch->>'gid' IS DISTINCT FROM p_gid OR branch->>'node' IS DISTINCT FROM node->>'node_id'
    OR branch->>'database_oid' IS DISTINCT FROM native->>'database_oid' THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native prepared source differs from its original participant branch';
 END IF;
 original_xid:=(native->>'full_xid')::numeric;
 IF jsonb_array_length(branch->'shards')>0 THEN
  FOR group_id IN SELECT value::text::bigint FROM jsonb_array_elements(branch->'shards') LOOP
   transport:=partdist.native_branch_physical_transport(group_id,(manifest->>'gxid')::bigint,
     (manifest->>'coordinator_group')::bigint,original_xid);
   IF original_transport IS NOT NULL AND original_transport<>transport THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='one original native branch has inconsistent physical writer namespaces across its shards';
   END IF;
   original_transport:=transport;
   receipt:=partdist.native_driver_shard_prepared(group_id,(manifest->>'gxid')::bigint,
     (manifest->>'coordinator_group')::bigint,transport);
   receipts:=receipts||jsonb_build_array(receipt);
  END LOOP;
 END IF;
 IF partdist.native_prepared_scope_held(p_gid,native->>'full_xid') IS DISTINCT FROM true THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='prepared participant source lost its original native scope';
 END IF;
 RETURN observed||jsonb_build_object('finish_policy_version',1,'shard_receipts',receipts,
  'physical_transport',original_transport,'source_identity',node,'source_binding',binding);
END $vote$;
REVOKE ALL ON FUNCTION partdist.native_prepared_branch_vote_source(text,bytea) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.native_prepared_driver_vote_source(p_gid text,p_seal bytea)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $vote$
DECLARE observed jsonb; branch jsonb;
BEGIN
 observed:=partdist.native_prepared_branch_vote_source(p_gid,p_seal);
 branch:=observed->'manifest'->'participants'->((observed->>'branch_index')::integer);
 IF branch->>'is_driver' IS DISTINCT FROM 'true' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='driver-only prepared source cannot substitute another participant branch';
 END IF;
 RETURN observed;
END $vote$;
REVOKE ALL ON FUNCTION partdist.native_prepared_driver_vote_source(text,bytea) FROM PUBLIC;
