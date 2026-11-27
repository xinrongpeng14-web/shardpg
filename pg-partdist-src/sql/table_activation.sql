-- Activation is a fixed metadata operation after real physical admission.
-- The control RDL is its authority. SQL rows are replayable projections and
-- local PG receipts are atomic with removal of the two known CHECK fences.
-- No business-protocol setting is disabled by any endpoint in this file.
CREATE TABLE IF NOT EXISTS partdist.table_activation_authorization (
 operation_id uuid PRIMARY KEY, payload jsonb NOT NULL,
 control_index bigint NOT NULL CHECK(control_index>0),
 control_term bigint NOT NULL CHECK(control_term>0),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS partdist.table_activation_local (
 operation_id uuid NOT NULL REFERENCES partdist.table_activation_authorization(operation_id),
 relation_id oid NOT NULL, relfilenode oid NOT NULL,
 system_identifier text NOT NULL, incarnation uuid NOT NULL,
 released_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(operation_id,relation_id)
);
REVOKE ALL ON partdist.table_activation_authorization,partdist.table_activation_local FROM PUBLIC;
ALTER TABLE partdist.shardpg_onboarding_operation DROP CONSTRAINT IF EXISTS shardpg_onboarding_operation_state_check;
ALTER TABLE partdist.shardpg_onboarding_operation ADD CONSTRAINT shardpg_onboarding_operation_state_check
 CHECK(state IN ('schema_ready','partial','awaiting_membership','activation_authorized','active'));

CREATE OR REPLACE FUNCTION partdist.table_activation_manifest(p_operation uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.shardpg_onboarding_operation%ROWTYPE; result jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='table activation manifest requires the coordinator superuser';
 END IF;
 SELECT * INTO STRICT op FROM partdist.shardpg_onboarding_operation WHERE operation_id=p_operation;
 IF op.cluster_uuid::text IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR NOT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
     WHERE c.oid=op.table_oid AND c.relfilenode=op.table_relfilenode AND c.relname=op.table_name
       AND n.nspname=op.table_schema AND c.relkind='r' AND c.relpersistence='p')
    OR EXISTS((SELECT shardid FROM pg_dist_shard WHERE logicalrelid=op.table_oid EXCEPT
               SELECT shard_id FROM partdist.shardpg_onboarding_shard WHERE operation_id=p_operation)
      UNION ALL(SELECT shard_id FROM partdist.shardpg_onboarding_shard WHERE operation_id=p_operation EXCEPT
               SELECT shardid FROM pg_dist_shard WHERE logicalrelid=op.table_oid)) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table activation identity or allocated shard set changed';
 END IF;
 result:=jsonb_build_object('cluster_uuid',op.cluster_uuid,'operation_id',op.operation_id,
  'schema',op.table_schema,'table',op.table_name,'followers',op.requested_replicas,
  'shards',(SELECT jsonb_agg(jsonb_build_array(shard_id,shard_id+1) ORDER BY shard_id)
             FROM partdist.shardpg_onboarding_shard WHERE operation_id=p_operation));
 IF result->'shards' IS NULL OR octet_length(result::text)>767 THEN
  RAISE EXCEPTION USING ERRCODE='54000',MESSAGE='table activation manifest exceeds the current single-record control format',
   HINT='Keep the table fenced. Large manifests require a chunked authorization protocol; do not omit shards from the request.';
 END IF;
 RETURN result;
END $fn$;
REVOKE ALL ON FUNCTION partdist.table_activation_manifest(uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.table_activation_request_check(p jsonb)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE expected jsonb; proof jsonb; relation_id oid;
BEGIN
 expected:=partdist.table_activation_manifest((p->>'operation_id')::uuid);
 IF expected IS DISTINCT FROM p THEN
  RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='table activation request differs from its original immutable manifest';
 END IF;
 SELECT table_oid INTO STRICT relation_id FROM partdist.shardpg_onboarding_operation
  WHERE operation_id=(p->>'operation_id')::uuid;
 -- Schema/layout and the physical TOAST translation must be verified before
 -- an authorization can exist. The matching replay implementation supplies
 -- this verifier; an incomplete SQL/binary upgrade fails before proposal.
 PERFORM partdist.replica_schema_readiness((p->>'operation_id')::uuid);
 proof:=partdist.shardpg_onboarding_readiness(relation_id::regclass);
 RETURN proof->>'state'='table_replicas_verified' AND proof->>'operation_id'=p->>'operation_id';
END $fn$;
REVOKE ALL ON FUNCTION partdist.table_activation_request_check(jsonb) FROM PUBLIC;

-- The control leader obtains fresh checks through an independent coordinator
-- connection. It never trusts a caller-supplied readiness JSON document.
CREATE OR REPLACE FUNCTION partdist.table_activation_validate_request(p jsonb)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE raw text; coordinator integer:=current_setting('pg_raft.coordinator_node_id')::integer;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR p->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid() THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='activation validation requires the matching cluster superuser';
 END IF;
 raw:=partdist.node_exec(coordinator,format('SELECT partdist.table_activation_request_check(%L::jsonb)::text',p::text));
 RETURN raw IS NOT DISTINCT FROM 'true';
END $fn$;
REVOKE ALL ON FUNCTION partdist.table_activation_validate_request(jsonb) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_table_activation_propose(text) RETURNS bigint
AS '$libdir/pg_raft','pg_raft_table_activation_propose' LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.pg_raft_table_activation_propose(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.raft_apply_table_activation(p jsonb,p_index bigint,p_term bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE old partdist.table_activation_authorization%ROWTYPE; item jsonb; op uuid; prev bigint:=0;
BEGIN
 IF p_index IS NULL OR p_index<=0 OR p_term IS NULL OR p_term<=0 OR jsonb_typeof(p) IS DISTINCT FROM 'object'
    OR (SELECT count(*) FROM jsonb_object_keys(p))<>6
    OR NOT(p ?& ARRAY['cluster_uuid','operation_id','schema','table','followers','shards'])
    OR p->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR jsonb_typeof(p->'shards') IS DISTINCT FROM 'array'
    OR jsonb_array_length(p->'shards')=0 OR octet_length(p::text)>767
    OR coalesce(p->>'schema','')='' OR coalesce(p->>'table','')=''
    OR (p->>'followers')::integer NOT BETWEEN 1 AND 16 THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='invalid committed table activation manifest';
 END IF;
 op:=(p->>'operation_id')::uuid;
 IF op IS NULL OR op='00000000-0000-0000-0000-000000000000'::uuid THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='invalid table activation operation identity';
 END IF;
 FOR item IN SELECT value FROM jsonb_array_elements(p->'shards') LOOP
  IF jsonb_typeof(item)<>'array' OR jsonb_array_length(item)<>2 OR (item->>0)::bigint<=prev
     OR (item->>1)::bigint<>(item->>0)::bigint+1 OR NOT EXISTS(
      SELECT 1 FROM partdist.raft_group_genesis WHERE group_id=(item->>0)::bigint
       AND generation=(item->>1)::bigint AND state='allocated') THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='table activation allocation history is inconsistent';
  END IF;
  prev:=(item->>0)::bigint;
 END LOOP;
 SELECT * INTO old FROM partdist.table_activation_authorization WHERE operation_id=op;
 IF FOUND THEN
  IF old.payload IS DISTINCT FROM p OR old.control_index<>p_index OR old.control_term<>p_term THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='table activation authorization conflicts with committed history';
  END IF;
  RETURN true;
 END IF;
 INSERT INTO partdist.table_activation_authorization(operation_id,payload,control_index,control_term)
 VALUES(op,p,p_index,p_term);
 UPDATE partdist.shardpg_onboarding_operation SET state='activation_authorized',updated_at=clock_timestamp()
  WHERE operation_id=op AND state<>'active';
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.raft_apply_table_activation(jsonb,bigint,bigint) FROM PUBLIC;

-- A node synchronized AFTER activation receives an unfenced logical metadata
-- table from Citus; it never owned that table's original local fence receipt.
-- Reconstruct that metadata receipt from current coordinator authority only.
-- Physical replica receipts are NOT reconstructible through this endpoint.
CREATE OR REPLACE FUNCTION partdist.table_activation_metadata_authority(p_operation uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.shardpg_onboarding_operation%ROWTYPE;
 auth partdist.table_activation_authorization%ROWTYPE; receipt partdist.table_activation_local%ROWTYPE;
 identity jsonb; registered jsonb; members jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id')
    OR current_setting('shardpg.first_shard_coordinator')<>'on'
    OR current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on'
    OR EXISTS(SELECT 1 FROM pg_prepared_xacts) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata activation authority requires the durable VACU coordinator';
 END IF;
 SELECT * INTO STRICT op FROM partdist.shardpg_onboarding_operation WHERE operation_id=p_operation;
 SELECT * INTO STRICT auth FROM partdist.table_activation_authorization WHERE operation_id=p_operation;
 SELECT * INTO STRICT receipt FROM partdist.table_activation_local WHERE operation_id=p_operation AND relation_id=op.table_oid;
 identity:=partdist.pg_raft_node_identity_status();
 registered:=partdist.pg_raft_registered_node_identity(current_setting('pg_raft.node_id')::integer);
 members:=partdist.pg_raft_membership_status(0);
 IF op.state<>'active' OR auth.payload IS DISTINCT FROM partdist.table_activation_manifest(p_operation)
    OR identity->>'state' IS DISTINCT FROM 'active' OR registered->>'state' IS DISTINCT FROM 'active'
    OR identity->>'system_identifier' IS DISTINCT FROM registered->>'system_identifier'
    OR identity->>'incarnation' IS DISTINCT FROM registered->>'incarnation'
    OR receipt.system_identifier IS DISTINCT FROM identity->>'system_identifier'
    OR receipt.incarnation::text IS DISTINCT FROM identity->>'incarnation'
    OR members->>'phase' IS DISTINCT FROM 'stable' OR members->>'local_voter' IS DISTINCT FROM 'true'
    OR NOT coalesce((members->>'last_applied')::bigint>=auth.control_index,false)
    OR NOT EXISTS(SELECT 1 FROM pg_class WHERE oid=receipt.relation_id AND relfilenode=receipt.relfilenode)
    OR EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=op.table_oid
       AND conname IN ('shardpg_onboarding_write_fence','shardpg_learner_write_fence')) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='coordinator metadata activation authority or original receipt is incomplete';
 END IF;
 RETURN jsonb_build_object('authorization',to_jsonb(auth)-'created_at','metadata',partdist.node_metadata_observation(),
  'schema',partdist.replica_schema_signature(op.table_oid));
END $fn$;
REVOKE ALL ON FUNCTION partdist.table_activation_metadata_authority(uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.activation_wal_ready(bigint,bigint,oid) RETURNS boolean
AS '$libdir/pg_partdist','partdist_activation_wal_ready' LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.activation_wal_ready(bigint,bigint,oid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.table_activation_local_check(p_rel oid,p_operation uuid)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false AS $fn$
DECLARE auth partdist.table_activation_authorization%ROWTYPE; receipt partdist.table_activation_local%ROWTYPE;
 identity jsonb; registered jsonb; members jsonb; baseline jsonb; relation_row record;
 authority jsonb; local_metadata jsonb;
 shard bigint; logical_id oid; physical bigint; constraint_row record; fence_count integer:=0;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR current_setting('shardpg.first_shard_coordinator')<>'on'
    OR current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on'
    OR EXISTS(SELECT 1 FROM pg_prepared_xacts) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation release requires VACU, durable writes and no unresolved prepared transactions';
 END IF;
 PERFORM set_config('synchronous_commit','on',true);
 SELECT * INTO STRICT auth FROM partdist.table_activation_authorization WHERE operation_id=p_operation;
 members:=partdist.pg_raft_membership_status(0);
 IF members IS NULL OR auth.payload->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR (members->>'last_applied')::bigint<auth.control_index THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table activation control authorization is not applied locally';
 END IF;
 identity:=partdist.pg_raft_node_identity_status();
 registered:=partdist.pg_raft_registered_node_identity(current_setting('pg_raft.node_id')::integer);
 IF identity->>'state' IS DISTINCT FROM 'active' OR registered->>'state' IS DISTINCT FROM 'active'
    OR identity->>'system_identifier' IS DISTINCT FROM registered->>'system_identifier'
    OR identity->>'incarnation' IS DISTINCT FROM registered->>'incarnation' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation node identity is not current';
 END IF;
 SELECT c.*,n.nspname INTO STRICT relation_row FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.oid=p_rel;
 SELECT global_shard_id,logical_relid INTO shard,logical_id FROM partdist.shard_identity WHERE local_oid=p_rel;
 IF shard IS NULL THEN
  IF relation_row.nspname<>auth.payload->>'schema' OR relation_row.relname<>auth.payload->>'table'
     OR NOT EXISTS(SELECT 1 FROM pg_dist_partition WHERE logicalrelid=p_rel AND partmethod='h')
     OR NOT EXISTS(SELECT 1 FROM pg_dist_node WHERE nodename=registered->>'hostname'
          AND nodeport=(registered->>'port')::integer AND isactive AND hasmetadata AND noderole='primary') THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation relation is not the authorized metadata table';
  END IF;
 ELSE
  IF NOT(auth.payload->'shards' @> jsonb_build_array(jsonb_build_array(shard,shard+1)))
     OR NOT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
          WHERE c.oid=logical_id AND c.relname=auth.payload->>'table' AND n.nspname=auth.payload->>'schema') THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation relation is not an authorized physical shard';
  END IF;
  members:=partdist.pg_raft_membership_status(shard);
  IF members IS NULL OR members->>'phase' IS DISTINCT FROM 'stable' OR members->>'local_voter' IS DISTINCT FROM 'true'
     OR members->'learners'<>'[]'::jsonb OR members->'effective_old_voters' IS DISTINCT FROM members->'committed_voters'
     OR members->'effective_new_voters'<>'[]'::jsonb
     OR jsonb_array_length(members->'committed_voters')<>(auth.payload->>'followers')::integer+1
     OR members->>'last_applied' IS DISTINCT FROM members->>'journal_commit_index'
     OR members->>'last_log_index' IS DISTINCT FROM members->>'journal_commit_index' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation shard is not an applied member of a stable final configuration';
  END IF;
  IF partdist.activation_wal_ready(shard,shard+1,p_rel) IS DISTINCT FROM true THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='physical activation is waiting for its local recovery WAL seal';
  END IF;
  physical:=partdist.pg_raft_group_committed_plsn(shard);
  IF partdist.replay_schema_ready(p_rel) IS DISTINCT FROM true THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation replica tuple-layout recovery metadata is unavailable';
  END IF;
  IF members->>'role'='leader' THEN
   -- Physical bytes and a consensus role alone do not finish the local
   -- handover. Its callback can still be retrying a durable fileset record;
   -- removing the table fence then would publish an active table whose
   -- first ordinary SELECT is rejected as replica-shell access. Observe the
   -- existing native promoted-role proof, without setting that role here.
   IF partdist.pg_raft_group_service_ready(shard) IS DISTINCT FROM true
      OR partdist.shard_promoted_selfheld(p_rel) IS DISTINCT FROM true THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation leader handover is pending',
     DETAIL=format('group=%s local_oid=%s operation=%s',shard,p_rel,p_operation),
     HINT='Wait for the original committed primary-switch callback to complete. Retry the same activation; do not change replay flags or promoted markers.';
   END IF;
   IF NOT partdist.pg_raft_group_local_primary_ready(shard,p_rel,physical) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation leader physical recovery is incomplete';
   END IF;
  ELSE
   baseline:=partdist.shard_baseline_status(p_rel);
   IF baseline->>'state' IS DISTINCT FROM 'complete' OR baseline->>'baseline_durable' IS DISTINCT FROM 'true'
      OR baseline->>'checkpoint_durable' IS NULL OR physical IS NULL
      OR (baseline->>'checkpoint_durable')::bigint<physical THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation follower baseline or durable replay checkpoint is incomplete';
   END IF;
  END IF;
 END IF;
 IF relation_row.relkind<>'r' OR relation_row.relpersistence<>'p' OR relation_row.relfilenode=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation relation storage is incompatible';
 END IF;
 SELECT * INTO receipt FROM partdist.table_activation_local WHERE operation_id=p_operation AND relation_id=p_rel;
 IF FOUND AND (receipt.relfilenode<>relation_row.relfilenode OR receipt.system_identifier<>identity->>'system_identifier'
      OR receipt.incarnation<>(identity->>'incarnation')::uuid) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation receipt belongs to a different relation or node incarnation';
 END IF;
 FOR constraint_row IN SELECT * FROM pg_constraint WHERE conrelid=p_rel
    AND conname IN ('shardpg_onboarding_write_fence','shardpg_learner_write_fence') LOOP
  -- Citus/CREATE LIKE may mark a copied CHECK(false) as validated because
  -- its newly created table is empty. Both forms still enforce all writes.
  IF constraint_row.contype<>'c' OR pg_get_expr(constraint_row.conbin,p_rel)<>'false' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation write fence definition changed';
  END IF;
  fence_count:=fence_count+1;
 END LOOP;
 IF shard IS NULL AND fence_count=0 AND receipt.operation_id IS NULL
    AND NOT citus_is_coordinator() THEN
  -- This is a rebuildable, empty logical metadata object. A physical shard
  -- still requires its original fence or atomic release receipt below. Bind
  -- the reconstruction to authenticated current coordinator state, exact
  -- authorization, complete metadata and the active local incarnation.
  IF pg_relation_size(p_rel)<>0 OR EXISTS(SELECT 1 FROM partdist.shard_identity WHERE local_oid=p_rel)
     OR NOT EXISTS(SELECT 1 FROM pg_dist_node WHERE nodename=registered->>'hostname'
       AND nodeport=(registered->>'port')::integer AND isactive AND hasmetadata AND metadatasynced AND noderole='primary') THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='unreceipted logical activation requires empty synchronized metadata storage';
  END IF;
  authority:=partdist.node_exec(current_setting('pg_raft.coordinator_node_id')::integer,
    format('SELECT partdist.table_activation_metadata_authority(%L::uuid)::text',p_operation))::jsonb;
  local_metadata:=partdist.node_metadata_observation();
  IF authority->'authorization' IS DISTINCT FROM (to_jsonb(auth)-'created_at')
     OR authority->'schema' IS DISTINCT FROM partdist.replica_schema_signature(p_rel)
     OR authority->'metadata'->'nodes' IS DISTINCT FROM local_metadata->'nodes'
     OR authority->'metadata'->'shards' IS DISTINCT FROM local_metadata->'shards'
     OR authority->'metadata'->>'prepared' IS DISTINCT FROM '0'
     OR local_metadata->>'prepared' IS DISTINCT FROM '0' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='logical metadata activation differs from current coordinator authority';
  END IF;
  RETURN true;
 END IF;
 IF (fence_count=0)<>(receipt.operation_id IS NOT NULL) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation fence and durable local receipt disagree',
   DETAIL=format('relation=%s shard=%s fences=%s receipt=%s',p_rel,coalesce(shard::text,'logical metadata'),fence_count,receipt.operation_id IS NOT NULL),
   HINT='Preserve the relation and operation records; do not remove constraints or insert receipt rows manually.';
 END IF;
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.table_activation_local_check(oid,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.table_activation_local_record(p_rel oid,p_operation uuid)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE identity jsonb:=partdist.pg_raft_node_identity_status();
BEGIN
 IF EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=p_rel AND conname IN
    ('shardpg_onboarding_write_fence','shardpg_learner_write_fence')) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation fences remain before receipt commit';
 END IF;
 INSERT INTO partdist.table_activation_local(operation_id,relation_id,relfilenode,system_identifier,incarnation)
 SELECT p_operation,p_rel,relfilenode,identity->>'system_identifier',(identity->>'incarnation')::uuid
 FROM pg_class WHERE oid=p_rel ON CONFLICT DO NOTHING;
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.table_activation_local_record(oid,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.release_activation_fences(oid,uuid) RETURNS boolean
AS '$libdir/pg_partdist','partdist_release_activation_fences' LANGUAGE C STRICT VOLATILE
SET citus.enable_ddl_propagation=off SET citus.override_table_visibility=false;
REVOKE ALL ON FUNCTION partdist.release_activation_fences(oid,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.activate_table_oid(p_table oid)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.shardpg_onboarding_operation%ROWTYPE; manifest jsonb; observed jsonb; status jsonb;
 activation_auth partdist.table_activation_authorization%ROWTYPE;
 coordinator record; participant record; item jsonb; endpoint record; voter integer; leader integer;
 idx bigint; raw text; relation_id oid; complete boolean; attempt integer;
 error_code text; error_message text; error_detail text; error_hint text;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table activation must connect to the Citus coordinator';
 END IF;
 SELECT * INTO STRICT op FROM partdist.shardpg_onboarding_operation WHERE table_oid=p_table;
 PERFORM pg_advisory_xact_lock(1936748899,(op.table_oid::bigint%2147483647)::integer);
 manifest:=partdist.table_activation_manifest(op.operation_id);
 SELECT n.hostname,n.port INTO STRICT coordinator FROM partdist.node_map n
 WHERE n.node_id=current_setting('pg_raft.coordinator_node_id')::integer AND n.status='active';
 IF op.state='active' THEN
  -- A completed request is historical completion, not a new activation or
  -- a current-health audit. Recheck the original immutable authorization
  -- against the independent control journal and the coordinator's atomic
  -- fence-release receipt. Do not republish routes or make a completed retry
  -- depend on a fresh full-cluster physical scan. Business access continues
  -- to enforce the current leader/recovery gates independently.
  SELECT * INTO STRICT activation_auth FROM partdist.table_activation_authorization
   WHERE operation_id=op.operation_id;
  IF activation_auth.payload IS DISTINCT FROM manifest
     OR partdist.table_activation_local_check(op.table_oid,op.operation_id) IS DISTINCT FROM true THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed table activation identity or local receipt is inconsistent';
  END IF;
  leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
  raw:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_table_activation_propose(%L)::text',manifest::text));
  IF raw IS DISTINCT FROM activation_auth.control_index::text THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed table activation journal confirmation is pending',
    HINT='Retain the original table and operation. Restore control connectivity and retry the same request.';
  END IF;
  step:='table_active';detail:=jsonb_build_object('operation_id',op.operation_id,
   'control_index',activation_auth.control_index,'table',format('%I.%I',op.table_schema,op.table_name),
   'business_flow','VACU','already_active',true,'historical_completion',true,
   'current_replica_health_checked',false,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
 END IF;
 -- Restart/leadership changes legitimately invalidate a previous route's
 -- term. Reconcile through the normal independent management endpoint before
 -- readiness; never patch partition_map or Citus placements in this caller.
 FOR item IN SELECT value FROM jsonb_array_elements(manifest->'shards') LOOP
  BEGIN
   PERFORM partdist.addr_exec(coordinator.hostname,coordinator.port,
    format('SELECT detail FROM shardpg.sync_replica_route(%s)',item->>0));
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
    error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
   -- Route publication uses independent committed requests. A readiness
   -- race after membership verification is pending work, not permission to
   -- replace the operation or rerun DDL. Preserve hard errors as errors.
   IF error_code NOT IN ('55000','55P03','P0001') OR NOT (
      error_message LIKE '%physical recovery proof is pending%'
      OR error_message LIKE '%transition is busy%'
      OR error_message LIKE '%changed while verifying replica route%'
      OR error_message LIKE '%metadata projections are pending or superseded%'
       OR error_message LIKE '%replica route requires the stable committed data leader configuration%'
      OR error_message LIKE '%changed during replica-route publication%') THEN RAISE; END IF;
   step:='activation_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
    'stage','replica_route','shard_id',(item->>0)::bigint,'outcome','pending',
    'sqlstate',error_code,'message',error_message,'detail',error_detail,'hint',error_hint,
    'retry_same_operation',true,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
  END;
 END LOOP;
 leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
 raw:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_table_activation_propose(%L)::text',manifest::text));
 IF NOT coalesce(raw ~ '^[1-9][0-9]*$',false) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table activation proposal result is unknown',
   HINT='Restore connectivity and retry the same table operation; retain the existing physical replicas.';
 END IF;
 idx:=raw::bigint;
 FOR attempt IN 1..30 LOOP
  complete:=true;
  FOR participant IN SELECT nodename,nodeport FROM pg_dist_node WHERE isactive AND hasmetadata AND noderole='primary' LOOP
   -- An asynchronously applied authorization may not exist on this node
   -- yet. addr_exec represents no row/NULL as empty text; it is pending
   -- observation, never an empty JSON document or permission to activate.
   raw:=partdist.addr_exec(participant.nodename,participant.nodeport,format(
    'SELECT jsonb_build_object(''payload'',payload,''control_index'',control_index)::text FROM partdist.table_activation_authorization WHERE operation_id=%L::uuid',op.operation_id::text),false);
   observed:=nullif(btrim(raw),'')::jsonb;
   IF observed->'payload' IS DISTINCT FROM manifest OR (observed->>'control_index')::bigint IS DISTINCT FROM idx THEN complete:=false; END IF;
  END LOOP;
  EXIT WHEN complete;
  PERFORM pg_sleep(1);
 END LOOP;
 IF NOT complete THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table activation committed; metadata application is pending',
   DETAIL=format('operation=%s control_index=%s',op.operation_id,idx),HINT='Resume the same table after control application and connectivity recover.';
 END IF;
 -- The initial empty-node recovery predates replica creation. Require a
 -- durable local WAL cut for each exact voter before releasing any fence.
 complete:=true;
 FOR item IN SELECT value FROM jsonb_array_elements(manifest->'shards') LOOP
  SELECT n.* INTO STRICT endpoint FROM partdist.partition_map m JOIN partdist.node_map n ON n.node_id=m.primary_node
   WHERE m.partition_id=(item->>0)::oid AND n.status='active';
  status:=partdist.node_exec(endpoint.node_id,format('SELECT partdist.pg_raft_membership_status(%s)::text',item->>0))::jsonb;
  IF status->>'phase' IS DISTINCT FROM 'stable' OR jsonb_array_length(status->'committed_voters') IS DISTINCT FROM op.requested_replicas+1 THEN
   complete:=false; CONTINUE;
  END IF;
  FOR voter IN SELECT value::integer FROM jsonb_array_elements_text(status->'committed_voters') LOOP
   raw:=partdist.node_exec(voter,format('SELECT partdist.activation_wal_ready(%s,%s,local_oid)::text FROM partdist.shard_identity WHERE global_shard_id=%s',item->>0,item->>1,item->>0));
   IF raw IS DISTINCT FROM 'true' THEN complete:=false; END IF;
  END LOOP;
 END LOOP;
 IF NOT complete THEN
  step:='activation_pending';detail:=jsonb_build_object('operation_id',op.operation_id,'stage','replica_wal_seal',
   'retry_same_operation',true,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
 END IF;
 -- Release voting physical shards before logical metadata. Removed copies
 -- keep their fences and are never treated as active replicas by this step.
 FOR item IN SELECT value FROM jsonb_array_elements(manifest->'shards') LOOP
  SELECT n.* INTO STRICT endpoint FROM partdist.partition_map m JOIN partdist.node_map n ON n.node_id=m.primary_node
   WHERE m.partition_id=(item->>0)::oid AND n.status='active';
  status:=partdist.addr_exec(endpoint.hostname,endpoint.port,format('SELECT partdist.pg_raft_group_verify_replicas(%s)::text',item->>0))::jsonb;
  IF status->>'state' IS DISTINCT FROM 'voting_replicas_verified' OR status->>'generation' IS DISTINCT FROM item->>1
     OR jsonb_array_length(status->'committed_voters')<>op.requested_replicas+1 OR status->'learners'<>'[]'::jsonb THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table replica readiness changed after activation authorization';
  END IF;
  FOR voter IN SELECT value::integer FROM jsonb_array_elements_text(status->'committed_voters') LOOP
   raw:=partdist.node_exec(voter,format('SELECT local_oid::text FROM partdist.shard_identity WHERE global_shard_id=%s',item->>0));
   relation_id:=raw::oid;
   raw:=partdist.node_exec(voter,format('SELECT partdist.release_activation_fences(%s::oid,%L::uuid)::text',relation_id,op.operation_id::text));
   IF raw IS DISTINCT FROM 'true' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='physical fence release result is unknown',
     DETAIL=format('operation=%s shard=%s node=%s',op.operation_id,item->>0,voter),HINT='Retry the same table; the local PG receipt and constraints are committed atomically.';
   END IF;
  END LOOP;
 END LOOP;
 FOR participant IN SELECT nodename,nodeport FROM pg_dist_node WHERE isactive AND hasmetadata AND noderole='primary' ORDER BY nodeid LOOP
  raw:=partdist.addr_exec(participant.nodename,participant.nodeport,format(
   'SELECT partdist.release_activation_fences(%L::regclass::oid,%L::uuid)::text',format('%I.%I',op.table_schema,op.table_name),op.operation_id::text));
  IF raw IS DISTINCT FROM 'true' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='logical table fence release result is unknown',
    DETAIL=format('operation=%s endpoint=%s:%s',op.operation_id,participant.nodename,participant.nodeport),HINT='Retry the same table operation; do not replace the table or its journal.';
  END IF;
 END LOOP;
 UPDATE partdist.shardpg_onboarding_operation SET state='active',updated_at=clock_timestamp() WHERE operation_id=op.operation_id;
 step:='table_active';detail:=jsonb_build_object('operation_id',op.operation_id,'control_index',idx,
  'table',format('%I.%I',op.table_schema,op.table_name),'business_flow','VACU','source_cleanup_allowed',false);RETURN NEXT;
END $fn$;
REVOKE ALL ON FUNCTION partdist.activate_table_oid(oid) FROM PUBLIC;

-- Resolve a relation name in the caller's search path BEFORE entering the
-- fixed internal policy path. Literal customer and schema-qualified names
-- select the same immutable OID; the private implementation still checks its
-- original table receipt, manifest, control authorization and every replica.
CREATE OR REPLACE FUNCTION shardpg.activate_table(p_table text)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE AS $fn$
DECLARE relation_id oid;
BEGIN
 relation_id:=pg_catalog.to_regclass(p_table)::oid;
 IF relation_id IS NULL THEN
  RAISE EXCEPTION USING ERRCODE='42P01',MESSAGE=pg_catalog.format('table %s does not exist in the caller search path',p_table),
   HINT='Use the original schema-qualified table name; do not create a replacement table or operation.';
 END IF;
 RETURN QUERY SELECT * FROM partdist.activate_table_oid(relation_id);
END $fn$;
REVOKE ALL ON FUNCTION shardpg.activate_table(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_status(p_tbl regclass)
RETURNS jsonb LANGUAGE sql STABLE AS $fn$
 SELECT jsonb_build_object('operation_id',o.operation_id,'state',o.state,'table_oid',o.table_oid,
  'cluster_uuid',o.cluster_uuid,'replicas',o.requested_replicas,'admission_ready',o.state='active',
  'activation_control_index',(SELECT control_index FROM partdist.table_activation_authorization a WHERE a.operation_id=o.operation_id),
  'shards',coalesce((SELECT jsonb_agg(jsonb_build_object('shard_id',s.shard_id,'allocation_request',s.allocation_request,
   'placement_node',s.placement_node,'stage',s.stage,'outcome',s.outcome,'control_index',s.control_index,
   'attempts',s.attempts,'detail',s.detail) ORDER BY s.shard_id)
   FROM partdist.shardpg_onboarding_shard s WHERE s.operation_id=o.operation_id),'[]'::jsonb))
 FROM partdist.shardpg_onboarding_operation o WHERE o.table_oid=p_tbl
$fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_status(regclass) FROM PUBLIC;
