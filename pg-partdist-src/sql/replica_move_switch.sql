-- Check the immutable table authorization before any migration membership
-- change. This is an eligibility check only: the physical target and current
-- routing are still verified independently by the activation/cleanup paths.
CREATE OR REPLACE FUNCTION partdist.replica_move_protocol_preflight(p_group bigint,p_target integer,p_key text)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE leader integer; status jsonb; own jsonb; remote jsonb; node integer;
 old_voters jsonb; new_voters jsonb; transition record; observed jsonb;
 origin_index bigint; final_index bigint := 0; request_state text;
 query text := $q$SELECT jsonb_build_object(
  'raft',partdist.pg_raft_replication_protocol(),
  'partdist',partdist.pg_partdist_replication_protocol(),
  'first_shard_ready',partdist.dtx_router_hooks_ready(),
  'worker_create',partdist.worker_create_capabilities(),
  'voter_physical_status',to_regprocedure('partdist.replica_physical_status(bigint,boolean)') IS NOT NULL,
  'cleanup_lock_target',to_regprocedure('partdist.replica_cleanup_lock_target(text,bigint,uuid)') IS NOT NULL,
  'interfaces',jsonb_build_array(
   to_regprocedure('partdist.dtx_router_hooks_ready()') IS NOT NULL,
   to_regprocedure('partdist.partwal_conflict_durable_intent(oid)') IS NOT NULL,
   to_regprocedure('partdist.shard_storage_fence(oid)') IS NOT NULL,
   to_regprocedure('partdist.partwal_verify_foreign_and_sync_record(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea)') IS NOT NULL,
   to_regprocedure('partdist.partwal_verify_and_sync_record(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea)') IS NOT NULL,
   to_regprocedure('partdist.pg_raft_verify_committed_parwal(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea)') IS NOT NULL,
   to_regprocedure('partdist.pg_raft_group_cleanup_fence_capability(bigint,bigint,bigint,bigint,timestamp with time zone,boolean)') IS NOT NULL,
   to_regprocedure('partdist.pg_raft_group_cleanup_fence_propose(bigint,text,boolean)') IS NOT NULL,
   to_regprocedure('partdist.pg_raft_control_replica_route_proof(bigint,text)') IS NOT NULL,
   to_regprocedure('partdist.replica_cleanup_fence_authority(bigint,text,boolean)') IS NOT NULL))::text$q$;
 expected_raft jsonb := '{"protocol":1,"rdl_data_format":4,"learner_prefix_format":2,"follower_ingress":1,"exact_parwal_callback":1,"foreign_callback":1,"conflict_callback":1,"primary_switch_callback":1,"capture_required":true}'::jsonb;
 expected_partdist jsonb := '{"api_version":1,"exact_record_scoped_proof":1,"foreign_verifier":1,"durable_conflict_intent":1,"primary_switch_scoped_proof":1,"recovery_demote_scoped_proof":1,"partwal_sql_storage_fence":1,"prepare_capture_version":2,"storage_try_hook_installed":true,"storage_held_hook_installed":true,"capture_hook_required":true,"replicate_hook_required_for_touched":true,"prepare_hook_installed":true,"capture_hook_installed":true,"replicate_hook_installed":true}'::jsonb;
 expected_worker jsonb := '{"pg_symbol_present":true,"pg_version":1,"pg_bound":true,"scram_plus_probe_present":true,"scram_plus_probe_version":1,"citus_symbol_present":true,"citus_version":2,"citus_slot_nonnull":true,"citus_consumer_installed":true,"provider_version":2,"provider_callbacks_complete":true,"branch_verifier_present":true,"branch_set_verifier_present":true,"citus_task_provider_present":true,"citus_database_state_provider_present":true,"db_bind_provider_present":true,"recovery_database_provider_present":true,"recovery_fileset_provider_present":true}'::jsonb;
 -- The native immutable-layout implementation has its own actual callback
 -- profile. It does not install the legacy mutable-FSI provider or advertise
 -- that provider's callbacks as present. Both profiles require the real PG/
 -- Citus hook consumers and native database identity/recovery providers;
 -- typed authorization, layout, baseline and each write remain checked in
 -- the worker. This only selects a supported implementation, never an
 -- authorization or a reason to relax the first-shard coordination check.
 expected_native_worker jsonb := '{"pg_symbol_present":true,"pg_version":1,"pg_bound":true,"scram_plus_probe_present":true,"scram_plus_probe_version":1,"citus_symbol_present":true,"citus_version":2,"citus_slot_nonnull":true,"citus_consumer_installed":true,"db_bind_provider_present":true,"recovery_database_provider_present":true,"native_immutable_schema_profile_version":1}'::jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id')
    OR p_group IS NULL OR p_group<=0 OR p_target IS NULL OR p_target NOT BETWEEN 1 AND 65534 THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica protocol preflight requires the coordinator superuser and valid group/target';
 END IF;
 BEGIN
  EXECUTE query INTO own;
  leader:=partdist.group_leader_now(p_group,ARRAY[p_target]);
  IF leader IS NULL THEN RAISE EXCEPTION 'no reachable data-group leader'; END IF;
  status:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_membership_status(%s)::text',p_group))::jsonb;
 EXCEPTION WHEN OTHERS THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: group %s cannot inspect loaded protocol or leader: %s',p_group,SQLERRM),
   HINT='Check matching installed extension binaries, SQL, management authentication and data-group quorum; retry the original operation.';
 END;
 IF own->>'first_shard_ready' IS DISTINCT FROM 'true' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: group %s first-shard coordination is unavailable',p_group),
   HINT='Check the installed Citus branch and delegation hooks, VACU configuration and fsync; keep the source replica.';
 END IF;
 IF NOT(coalesce(own->'worker_create','{}'::jsonb) @> expected_worker)
    AND NOT(coalesce(own->'worker_create','{}'::jsonb) @> expected_native_worker) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: group %s worker creation prerequisites are incomplete',p_group),
   DETAIL=left(coalesce((own->'worker_create')::text,'no worker capability observation'),2000),
   HINT='Verify PG 0018 hook binding, PG 0020 SCRAM-PLUS probe, Citus 0005 consumers and either the complete legacy provider or native immutable schema profile v1; retain all replicas. A profile does not prove a particular creation authorization.';
 END IF;
 IF own->>'voter_physical_status' IS DISTINCT FROM 'true'
    OR own->'raft'->>'voter_local_recovery_proof' IS DISTINCT FROM '1' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica activation preflight: coordinator lacks the combined voter and target recovery proof',
   HINT='Install matching pg_raft and replica_recovery.sql on all participants before retrying.';
 END IF;
 IF own->>'cleanup_lock_target' IS DISTINCT FROM 'true' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica activation preflight: coordinator lacks the retired relation lookup required by source cleanup',
   HINT='Install the matching replica_move_cleanup.sql definitions before preparing or switching replicas.';
 END IF;
 IF NOT(coalesce(own->'raft','{}'::jsonb) @> expected_raft)
    OR NOT(coalesce(own->'partdist','{}'::jsonb) @> expected_partdist)
    OR own->'interfaces' IS DISTINCT FROM '[true,true,true,true,true,true,true,true,true,true]'::jsonb
    OR status->>'role' IS DISTINCT FROM 'leader'
    OR coalesce(status->>'phase','') NOT IN ('stable','joint')
    OR coalesce(status->>'committed_phase','') NOT IN ('stable','joint')
    OR status->>'effective_config_index' IS NULL OR status->>'effective_change_id' IS NULL
    OR jsonb_typeof(status->'committed_voters') IS DISTINCT FROM 'array' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: group %s coordinator protocol or committed voter configuration is incompatible',p_group),
   DETAIL=left(coalesce(jsonb_build_object('local_protocol',own,'leader_status',status)::text,'no observation'),2000),
   HINT='Install matching binary and SQL interfaces, enable all capture/replication hooks and restore a stable data leader before retrying.';
 END IF;
 IF jsonb_array_length(status->'committed_voters')=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: group %s has an empty committed voter set',p_group),
   HINT='Recover the verified data-group membership before retrying.';
 END IF;
 old_voters:=status->'committed_voters';
 new_voters:='[]'::jsonb;
 IF status->>'phase'='joint' OR status->>'committed_phase'='joint' THEN
  -- The effective phase changes on append, while the committed phase
  -- changes on commit. Check the protocol on both sets of endpoints until
  -- FINAL commits, and match the journal positions to the original request.
  IF status->>'committed_phase'='stable' THEN
   request_state:='durable_uncommitted';
   origin_index:=(status->>'effective_config_index')::bigint;
   new_voters:=status->'effective_new_voters';
   IF origin_index<=(status->>'journal_commit_index')::bigint
      OR status->'effective_old_voters' IS DISTINCT FROM old_voters THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica activation preflight: inconsistent pending JOINT on data leader';
   END IF;
  ELSE
   origin_index:=(status->>'config_index')::bigint;
   new_voters:=status->'committed_new_voters';
   IF status->>'phase'='stable' THEN
    request_state:='final_durable_uncommitted';
    final_index:=(status->>'effective_config_index')::bigint;
    IF status->'effective_old_voters' IS DISTINCT FROM new_voters
       OR final_index<=(status->>'journal_commit_index')::bigint THEN
     RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica activation preflight: inconsistent pending FINAL on data leader';
    END IF;
   ELSE
    request_state:='joint_committed';
   END IF;
  END IF;
  IF jsonb_typeof(new_voters)='array' THEN
   SELECT c.change_id, c.change_action, op.source_node INTO transition
   FROM partdist.scale_operation op
   JOIN partdist.scale_operation_change c USING(operation_key)
   WHERE op.operation_key=p_key AND op.operation_kind='move_replica'
     AND p_group=ANY(op.shard_ids) AND op.target_node=p_target AND c.group_id=p_group
     AND c.change_id::text=status->>'effective_change_id'
     AND ((c.change_action='learner_promote' AND NOT old_voters @> to_jsonb(ARRAY[p_target])
           AND new_voters @> (old_voters || to_jsonb(ARRAY[p_target]))
           AND jsonb_array_length(new_voters)=jsonb_array_length(old_voters)+1)
       OR (c.change_action='member_remove' AND NOT new_voters @> to_jsonb(ARRAY[op.source_node])
           AND old_voters @> (new_voters || to_jsonb(ARRAY[op.source_node]))
           AND jsonb_array_length(old_voters)=jsonb_array_length(new_voters)+1));
   IF FOUND THEN
    observed:=partdist.node_exec(leader,format(
     'SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',p_group,transition.change_id))::jsonb;
    IF observed->>'group_id' IS DISTINCT FROM p_group::text
       OR observed->>'generation' IS DISTINCT FROM status->>'generation'
       OR observed->>'origin_index' IS DISTINCT FROM origin_index::text
       OR observed->>'final_index' IS DISTINCT FROM final_index::text
       OR observed->>'origin_event' IS DISTINCT FROM (CASE transition.change_action WHEN 'learner_promote' THEN '2' ELSE '3' END)
       OR observed->>'target_node' IS DISTINCT FROM (CASE transition.change_action WHEN 'learner_promote' THEN p_target ELSE transition.source_node END)::text
       OR observed->>'state' IS DISTINCT FROM request_state THEN
     observed:=NULL;
    END IF;
   END IF;
  END IF;
  IF observed IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='55000',
    MESSAGE=format('replica activation preflight: group %s joint configuration does not match the original migration request',p_group),
    DETAIL=format('leader=%s generation=%s expected=%s origin=%s final=%s operation=%s',leader,status->>'generation',request_state,origin_index,final_index,coalesce(p_key,'(none)')),
    HINT='Resume the original migration with its existing operation key after the group leader and committed member history are available.';
  END IF;
 END IF;
 FOR node IN SELECT DISTINCT n FROM (
  SELECT (value #>> '{}')::integer AS n FROM jsonb_array_elements(old_voters || new_voters)
  UNION ALL SELECT p_target) nodes ORDER BY n LOOP
  BEGIN
   remote:=partdist.node_exec(node,query)::jsonb;
  EXCEPTION WHEN OTHERS THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: node %s loaded protocol check failed: %s',node,SQLERRM),
    HINT='Check this node''s installed extensions, preloaded modules, authentication and connectivity; retain the source replica.';
  END;
  IF remote->>'cleanup_lock_target' IS DISTINCT FROM 'true' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: node %s lacks the retired relation lookup required by source cleanup',node),
    HINT='Install the matching replica_move_cleanup.sql definitions on this node and repeat the original operation.';
  END IF;
  IF remote IS DISTINCT FROM own THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: node %s loaded protocol or required SQL interfaces differ from coordinator',node),
    DETAIL=left(coalesce(remote::text,'no observation'),2000),
    HINT='Install matching binary and SQL interfaces and restart this node in a controlled maintenance window before retrying.';
  END IF;
 END LOOP;
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_protocol_preflight(bigint,integer,text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_move_protocol_preflight(p_group bigint,p_target integer)
RETURNS void LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
 SELECT partdist.replica_move_protocol_preflight(p_group,p_target,NULL::text)
$fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_protocol_preflight(bigint,integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_move_activation_preflight(p_group bigint,p_target integer,p_key text)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE logical_id oid; onboarding partdist.shardpg_onboarding_operation%ROWTYPE;
 auth partdist.table_activation_authorization%ROWTYPE; manifest jsonb; remote jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id')
    OR p_group IS NULL OR p_group<=0 OR p_target IS NULL OR p_target NOT BETWEEN 1 AND 65534 THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica activation preflight requires the coordinator superuser and valid group/target';
 END IF;
 SELECT logicalrelid INTO logical_id FROM pg_dist_shard WHERE shardid=p_group;
 IF logical_id IS NULL THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: shard %s has no logical table',p_group),
   HINT='Preserve the replicas and reconcile the original Citus shard identity before retrying.';
 END IF;
 SELECT * INTO onboarding FROM partdist.shardpg_onboarding_operation WHERE table_oid=logical_id;
 IF NOT FOUND OR onboarding.state IS DISTINCT FROM 'active' THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE=format('replica activation preflight: shard %s table lacks an active original onboarding record',p_group),
   HINT='Legacy tables need a verified activation-history upgrade before migration. Do not switch members, alter routes, or create authorization rows manually.';
 END IF;
 SELECT * INTO auth FROM partdist.table_activation_authorization WHERE operation_id=onboarding.operation_id;
 IF NOT FOUND THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE=format('replica activation preflight: shard %s has no committed original table activation authorization',p_group),
   HINT='Preserve the existing replicas and recover the original authorization; do not manufacture a replacement.';
 END IF;
 manifest:=partdist.table_activation_manifest(onboarding.operation_id);
 IF auth.payload IS DISTINCT FROM manifest OR auth.control_index<=0 OR auth.control_term<=0
    OR NOT(auth.payload->'shards' @> jsonb_build_array(jsonb_build_array(p_group,p_group+1))) THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE=format('replica activation preflight: shard %s authorization differs from its current immutable table manifest',p_group),
   HINT='Preserve the original table, authorization and replicas; reconcile their recorded identities before retrying.';
 END IF;
 PERFORM partdist.replica_move_protocol_preflight(p_group,p_target,p_key);
 BEGIN
  remote:=partdist.node_exec(p_target,format(
   'SELECT jsonb_build_object(''authorization'',(SELECT to_jsonb(a)-''created_at'' FROM partdist.table_activation_authorization a WHERE operation_id=%L::uuid),''control'',partdist.pg_raft_membership_status(0),''release_interface'',to_regprocedure(''partdist.release_activation_fences(oid,uuid)'') IS NOT NULL,''local_check_interface'',to_regprocedure(''partdist.table_activation_local_check(oid,uuid)'') IS NOT NULL,''local_record_interface'',to_regprocedure(''partdist.table_activation_local_record(oid,uuid)'') IS NOT NULL,''physical_interface'',to_regprocedure(''partdist.replica_physical_status(bigint)'') IS NOT NULL)::text',
   onboarding.operation_id))::jsonb;
 EXCEPTION WHEN OTHERS THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE=format('replica activation preflight: cannot read shard %s target authorization: %s',p_group,SQLERRM),
   HINT='Check target authentication, matching extension SQL/binaries and control-log recovery before switching members.';
 END;
 IF remote->>'release_interface' IS DISTINCT FROM 'true'
    OR remote->>'local_check_interface' IS DISTINCT FROM 'true'
    OR remote->>'local_record_interface' IS DISTINCT FROM 'true'
    OR remote->>'physical_interface' IS DISTINCT FROM 'true' THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE=format('replica activation preflight: shard %s target is missing a required activation or physical verification interface',p_group),
   DETAIL=left(coalesce(remote::text,'no observation'),2000),
   HINT='Install matching verified SQL and binaries on the target before switching members; interface presence alone is not physical recovery proof.';
 END IF;
 IF remote->'authorization' IS DISTINCT FROM (to_jsonb(auth)-'created_at')
    OR remote->'control'->>'cluster_uuid' IS DISTINCT FROM manifest->>'cluster_uuid'
    OR coalesce((remote->'control'->>'last_applied')::bigint,-1)<auth.control_index THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE=format('replica activation preflight: shard %s target has not applied the exact original table authorization',p_group),
   DETAIL=left(coalesce(remote::text,'no observation'),2000),
   HINT='Restore target control-log recovery and matching activation metadata; retain all replicas and retry.';
 END IF;
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_activation_preflight(bigint,integer,text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_move_activation_preflight(p_group bigint,p_target integer)
RETURNS void LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
 SELECT partdist.replica_move_activation_preflight(p_group,p_target,NULL::text)
$fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_activation_preflight(bigint,integer) FROM PUBLIC;

-- Resume the real JOINT/FINAL protocol using the operation's immutable UUIDs.
-- No SQL observation grants voting rights; C validates the independent log,
-- target recovery proof, identity and both majorities at each transition.
CREATE OR REPLACE FUNCTION partdist.replica_move_member_request(
 p_key text,p_group bigint,p_action text)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; leader integer; change uuid;
 action text; target integer; command text; raw text; answer jsonb;
 cause text; why text; detail text; hint text;
 observed_cause text; observed_why text; observed_detail text; observed_hint text;
 pending_reason text;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica membership requests require the coordinator superuser';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 IF op.operation_kind<>'move_replica' OR p_group<>ALL(op.shard_ids)
    OR op.confirmed_stage NOT IN ('learner_ready','membership_committed','route_committed','source_cleaned','complete')
    OR NOT EXISTS(SELECT 1 FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=p_group)
    OR NOT EXISTS(SELECT 1 FROM partdist.replica_restart_evidence WHERE operation_key=p_key
          AND group_id=p_group AND target_node=op.target_node AND state='restarted_observed') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica membership request lacks its verified preparation and restart history';
 END IF;
 -- Probe actual data-group roles, including both endpoints. A delayed route
 -- cannot make the old leader drive a change after an election.
 leader:=partdist.group_leader_now(p_group,ARRAY[op.source_node,op.target_node]);
 IF leader IS NULL OR leader<=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica membership has no reachable data leader',
    HINT='Restore the current quorum and retry the same operation; retain both copies.';
 END IF;
 CASE p_action
 WHEN 'promote' THEN action:='learner_promote';target:=op.target_node;
 WHEN 'promote_final' THEN action:='learner_promote';target:=op.target_node;
 WHEN 'remove' THEN action:='member_remove';target:=op.source_node;
 WHEN 'remove_final' THEN action:='member_remove';target:=op.source_node;
 ELSE RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='invalid replica membership action';
 END CASE;
 change:=partdist.scale_operation_change_id_remote(p_key,p_group,action);
 command:=CASE p_action
  WHEN 'promote' THEN format('SELECT partdist.pg_raft_group_promote_learner(%s,%s,%L::uuid)::text',p_group,target,change)
  WHEN 'remove' THEN format('SELECT partdist.pg_raft_group_remove_voter(%s,%s,%L::uuid)::text',p_group,target,change)
  ELSE format('SELECT partdist.pg_raft_group_finalize(%s,%L::uuid)::text',p_group,change) END;
 PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
  'membership_committed','unknown',jsonb_build_object('group_id',p_group,'action',p_action,'request_id',change));
 BEGIN
  raw:=partdist.node_exec(leader,command);
 EXCEPTION WHEN OTHERS THEN
  GET STACKED DIAGNOSTICS cause=RETURNED_SQLSTATE,why=MESSAGE_TEXT,detail=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
 END;
 -- After either a reply or a disconnect, observe the exact original UUID.
 -- Never allocate a second change because the first connection failed.
 BEGIN
  answer:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',p_group,change))::jsonb;
 EXCEPTION WHEN OTHERS THEN
  GET STACKED DIAGNOSTICS observed_cause=RETURNED_SQLSTATE,observed_why=MESSAGE_TEXT,
    observed_detail=PG_EXCEPTION_DETAIL,observed_hint=PG_EXCEPTION_HINT;
  answer:=NULL;
 END;
 IF answer->>'target_node' IS DISTINCT FROM target::text
    OR answer->>'origin_event' IS DISTINCT FROM (CASE action WHEN 'learner_promote' THEN '2' ELSE '3' END)
    OR answer->>'state' IS NULL
    OR (p_action IN ('promote_final','remove_final') AND answer->>'state'<>'final_committed')
    OR (p_action IN ('promote','remove') AND answer->>'state' NOT IN ('joint_committed','final_committed')) THEN
  -- A zero proposal reply is not an exception and does not prove rollback.
  -- Explain what the independent journal actually showed, while retaining
  -- both the original request error and a separate status-read error.
  pending_reason:=CASE answer->>'state'
   WHEN 'durable_uncommitted' THEN format(
    'original configuration is durable at index %s; observed commit index is %s',
    answer->>'origin_index',answer->>'local_commit_index')
   WHEN 'final_durable_uncommitted' THEN format(
    'final configuration is durable at index %s; observed commit index is %s',
    answer->>'final_index',answer->>'local_commit_index')
   WHEN 'joint_committed' THEN 'joint configuration is committed; final configuration is not confirmed'
   WHEN 'not_observed_locally' THEN 'this node has not observed the original request; this does not prove it was never persisted'
   ELSE CASE WHEN answer IS NULL THEN 'the original request status could not be read; its outcome remains unknown'
    ELSE 'the observed request identity or phase does not satisfy this transition' END END;
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE='replica membership transition remains pending or its result is unknown: '||pending_reason,
   DETAIL=jsonb_build_object('operation_key',p_key,'group_id',p_group,'action',p_action,'request_id',change,
    'leader',leader,'returned_index',raw,'observed',answer,'SQLSTATE',cause,'message',left(why,800),
    'detail',left(detail,1000),'hint',left(hint,800),
    'observation_error',CASE WHEN observed_cause IS NOT NULL THEN jsonb_build_object(
      'SQLSTATE',observed_cause,'message',left(observed_why,800),
      'detail',left(observed_detail,1000),'hint',left(observed_hint,800)) END)::text,
   HINT='Keep the same operation and request UUIDs. Check leader term, both voter sets, durable replication and the reported connection or lock error, then retry; do not remove replicas after a timeout.';
 END IF;
 RETURN answer||jsonb_build_object('request_id',change,'observed_node',leader);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_member_request(text,bigint,text) FROM PUBLIC;

-- Migration activates only its newly admitted copies. The original table
-- must already have committed activation authority; re-running whole-table
-- onboarding here would repeatedly verify unrelated groups and turn one
-- replica retry into a cluster-wide bootstrap. These fixed calls retain the
-- existing C fence-release policy and never change the VACU business path.
CREATE OR REPLACE FUNCTION partdist.replica_move_activate(p_key text,p_group bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; intent partdist.replica_move_intent%ROWTYPE;
 onboarding partdist.shardpg_onboarding_operation%ROWTYPE; auth partdist.table_activation_authorization%ROWTYPE;
 logical_oid oid; qualified text; target_oid oid; target jsonb; registered jsonb; route record; raw text;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica activation requires the coordinator';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 SELECT * INTO STRICT intent FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=p_group;
 IF op.operation_kind<>'move_replica' OR op.confirmed_stage NOT IN ('membership_committed','route_committed') OR p_group<>ALL(op.shard_ids) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica activation requires the original confirmed membership operation';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity(op.target_node);
 IF (registered-'ledger_commit_index') IS DISTINCT FROM (intent.target_identity-'ledger_commit_index') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica activation target identity changed';
 END IF;
 SELECT logicalrelid INTO STRICT logical_oid FROM pg_dist_shard WHERE shardid=p_group;
 SELECT * INTO STRICT onboarding FROM partdist.shardpg_onboarding_operation WHERE table_oid=logical_oid;
 SELECT * INTO STRICT auth FROM partdist.table_activation_authorization WHERE operation_id=onboarding.operation_id;
 IF onboarding.state<>'active' OR auth.payload->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR NOT(auth.payload->'shards' @> jsonb_build_array(jsonb_build_array(p_group,p_group+1))) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='migration cannot activate an unactivated or differently allocated table',
   HINT='Finish the original table onboarding operation before migrating its business replicas.';
 END IF;
 target:=partdist.node_exec(op.target_node,format('SELECT partdist.replica_physical_status(%s)::text',p_group))::jsonb;
 SELECT * INTO STRICT route FROM partdist.partition_map WHERE partition_id=p_group::oid;
 IF target->>'physical_ready' IS DISTINCT FROM 'true'
    OR target->'recovery_proof'->>'local_node' IS DISTINCT FROM op.target_node::text
    OR target->'recovery_proof'->>'local_voter' IS DISTINCT FROM 'true'
    OR target->'recovery_proof'->'committed_voters' @> to_jsonb(ARRAY[op.source_node])
    OR target->'recovery_proof'->>'generation' IS DISTINCT FROM route.replica_generation::text
    OR target->'recovery_proof'->>'config_index' IS DISTINCT FROM route.replica_config_index::text
    OR target->'recovery_proof'->>'config_term' IS DISTINCT FROM route.replica_config_term::text
    OR target->'recovery_proof'->>'current_term' IS DISTINCT FROM route.primary_term::text
    OR route.primary_node=op.source_node OR op.source_node=ANY(route.secondary_nodes)
    OR NOT(route.primary_node=op.target_node OR op.target_node=ANY(route.secondary_nodes))
    OR EXISTS(SELECT 1 FROM pg_dist_placement p JOIN pg_dist_node n ON n.groupid=p.groupid
       JOIN partdist.node_map m ON m.hostname=n.nodename AND m.port=n.nodeport
       WHERE p.shardid=p_group AND m.node_id=op.source_node) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica activation lacks matching current target recovery and published route',
   HINT='Retain both copies and resume the original switch after recovery or routing converges.';
 END IF;
 target_oid:=(target->>'local_oid')::oid;
 raw:=partdist.node_exec(op.target_node,format('SELECT partdist.release_activation_fences(%s::oid,%L::uuid)::text',target_oid,onboarding.operation_id));
 IF raw IS DISTINCT FROM 'true' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='migrated physical replica activation result is unknown; repeat the same operation';
 END IF;
 qualified:=format('%I.%I',onboarding.table_schema,onboarding.table_name);
 raw:=partdist.node_exec(op.target_node,format('SELECT partdist.release_activation_fences(%L::regclass::oid,%L::uuid)::text',qualified,onboarding.operation_id));
 IF raw IS DISTINCT FROM 'true' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='target logical table activation result is unknown; repeat the same operation';
 END IF;
 RETURN jsonb_build_object('state','replica_active','group_id',p_group,'target_node',op.target_node,
  'operation_key',p_key,'activation_operation',onboarding.operation_id,'business_flow','VACU','source_cleanup_allowed',false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_activate(text,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.check_replica_promotion_wal(oid)
RETURNS boolean AS '$libdir/pg_partdist','pg_partdist_check_replica_promotion_wal'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.check_replica_promotion_wal(oid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION shardpg.switch_replica_move(p_key text)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; intent partdist.replica_move_intent%ROWTYPE;
 coord record; g bigint; leader integer; proof jsonb; observation jsonb; registered jsonb;
 promoted jsonb; removed jsonb; members jsonb; raw text; answer jsonb; route jsonb;
 change uuid; action text;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica switching must connect to the coordinator';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,1);
 answer:=partdist.replica_move_completed(p_key);
 IF answer IS NOT NULL THEN step:='complete';detail:=answer;RETURN NEXT;RETURN; END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 IF op.operation_kind<>'move_replica' OR op.confirmed_stage NOT IN
    ('learner_ready','membership_committed','route_committed') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica switching requires completed learner preparation and restart verification',
   HINT='Use the same endpoints with shardpg.prepare_replica_move first. A cleaned or retired operation requires its cleanup status endpoint.';
 END IF;
 SELECT hostname,port INTO STRICT coord FROM partdist.node_map WHERE node_id=current_setting('pg_raft.coordinator_node_id')::integer;
 IF partdist.node_exec(op.target_node,'SELECT (partdist.node_recovery_ready() AND partdist.demux_is_ready())::text')::boolean IS DISTINCT FROM true THEN
  step:='target_recovery_pending';detail:=jsonb_build_object('operation_key',p_key,'target_node',op.target_node,
   'retry_same_request',true,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
 END IF;
 -- Validate every colocated table before making even the first membership
 -- proposal. A later group's missing authorization must not strand earlier
 -- groups after their source voters have been removed.
 FOREACH g IN ARRAY op.shard_ids LOOP
  PERFORM partdist.replica_move_activation_preflight(g,op.target_node,p_key);
  IF partdist.node_exec(op.target_node,format(
   'SELECT partdist.check_replica_promotion_wal(local_oid)::text FROM partdist.shard_identity WHERE global_shard_id=%s',g))::boolean IS DISTINCT FROM true THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica promotion WAL preflight has no verified target relation for group %s',g);
  END IF;
 END LOOP;
 FOREACH g IN ARRAY op.shard_ids LOOP
  SELECT * INTO STRICT intent FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=g;
  registered:=partdist.pg_raft_registered_node_identity(op.target_node);
  IF (registered-'ledger_commit_index') IS DISTINCT FROM (intent.target_identity-'ledger_commit_index') THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica target identity changed since preparation';
  END IF;
  -- A reply can be lost with JOINT durable but still uncommitted, or after
  -- it committed. Stable-prefix readiness is unavailable in either case.
  -- First resume the exact observed request, using the C journal lookup and
  -- both majorities, then finish its FINAL. Requiring a stable physical proof
  -- before this retry would strand a valid pending JOINT indefinitely.
  FOREACH action IN ARRAY ARRAY['learner_promote','member_remove'] LOOP
   change:=partdist.scale_operation_change_id_remote(p_key,g,action);
   leader:=partdist.group_leader_now(g,ARRAY[op.source_node,op.target_node]);
   answer:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',g,change))::jsonb;
   IF answer->>'state'='durable_uncommitted' THEN
    answer:=partdist.replica_move_member_request(p_key,g,CASE action WHEN 'learner_promote' THEN 'promote' ELSE 'remove' END);
   END IF;
   IF answer->>'state' IN ('joint_committed','final_durable_uncommitted') THEN
    PERFORM partdist.replica_move_member_request(p_key,g,CASE action WHEN 'learner_promote' THEN 'promote_final' ELSE 'remove_final' END);
   END IF;
  END LOOP;
  observation:=partdist.node_exec(op.target_node,format('SELECT partdist.replica_physical_status(%s)::text',g))::jsonb;
  IF observation->>'physical_ready' IS DISTINCT FROM 'true'
     OR NOT EXISTS(SELECT 1 FROM partdist.replica_restart_evidence r WHERE r.operation_key=p_key AND r.group_id=g
        AND r.state='restarted_observed' AND r.target_node=op.target_node
        AND r.post_observation->>'local_oid'=observation->>'local_oid'
        AND r.post_observation->>'registered_relfilenode'=observation->>'registered_relfilenode'
        AND r.post_observation->'local_incarnation'->>'local_incarnation'=observation->'local_incarnation'->>'local_incarnation'
        AND r.post_observation->'local_incarnation'->>'request_id'=observation->'local_incarnation'->>'request_id') THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica target no longer matches its recoverable restarted copy',
    DETAIL=left(observation::text,3000),HINT='Retain both copies and restore target recovery before repeating the same switch.';
  END IF;
  change:=partdist.scale_operation_change_id_remote(p_key,g,'member_remove');
  leader:=partdist.group_leader_now(g,ARRAY[op.source_node,op.target_node]);
  removed:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',g,change))::jsonb;
  IF removed->>'state'='final_committed' THEN
   IF removed->>'target_node' IS DISTINCT FROM op.source_node::text OR removed->>'origin_event' IS DISTINCT FROM '3' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed replica removal does not match its original source and request';
   END IF;
   change:=partdist.scale_operation_change_id_remote(p_key,g,'learner_promote');
   promoted:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',g,change))::jsonb;
   IF promoted->>'state' IS DISTINCT FROM 'final_committed' OR promoted->>'target_node' IS DISTINCT FROM op.target_node::text
      OR promoted->>'origin_event' IS DISTINCT FROM '2' OR NOT coalesce((promoted->>'final_index')::bigint<(removed->>'origin_index')::bigint,false) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed removal lacks its preceding original target promotion';
   END IF;
  ELSE
   -- Each call reuses its independently committed UUID and confirms its RDL
   -- history. Retries after FINAL need no new baseline or invitation.
   PERFORM partdist.replica_move_member_request(p_key,g,'promote');
   promoted:=partdist.replica_move_member_request(p_key,g,'promote_final');
   leader:=partdist.group_leader_now(g,ARRAY[op.source_node,op.target_node]);
   proof:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_verify_replicas(%s)::text',g))::jsonb;
   IF proof->>'state' IS DISTINCT FROM 'voting_replicas_verified'
      OR NOT(proof->'committed_voters' @> to_jsonb(ARRAY[op.target_node])) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='promoted replica configuration or physical catch-up is incomplete';
   END IF;
   IF leader=op.source_node THEN
    PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
     'membership_committed','unknown',jsonb_build_object('group_id',g,'action','transfer_leader','target',op.target_node));
    raw:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_transfer_leader(%s,%s,90000)',g,op.target_node));
    leader:=partdist.group_leader_now(g,ARRAY[op.source_node,op.target_node]);
    IF leader IS DISTINCT FROM op.target_node THEN
     RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica leader transfer remains pending or unknown',
      DETAIL=left(raw,1000),HINT='Retain source storage and retry this operation after election and physical recovery finish.';
    END IF;
   END IF;
   PERFORM partdist.replica_move_member_request(p_key,g,'remove');
   removed:=partdist.replica_move_member_request(p_key,g,'remove_final');
  END IF;
  leader:=partdist.group_leader_now(g,ARRAY[op.source_node,op.target_node]);
  proof:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_verify_replicas(%s)::text',g))::jsonb;
  members:=partdist.node_exec(op.source_node,format('SELECT partdist.pg_raft_membership_status(%s)::text',g))::jsonb;
  IF proof->>'state' IS DISTINCT FROM 'voting_replicas_verified'
     OR proof->>'phase' IS DISTINCT FROM 'stable'
     OR NOT(proof->'committed_voters' @> to_jsonb(ARRAY[op.target_node]))
     OR proof->'committed_voters' @> to_jsonb(ARRAY[op.source_node])
     OR members->>'local_voter' IS DISTINCT FROM 'false'
     OR members->>'role' IS DISTINCT FROM 'follower'
     OR members->'committed_voters' IS DISTINCT FROM proof->'committed_voters'
     OR members->>'config_index' IS DISTINCT FROM proof->>'config_index'
     OR (members->>'last_applied')::bigint<(removed->>'final_index')::bigint THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica removal committed but source fencing or final recovery remains unconfirmed',
    HINT='Keep source files; retry when the removed source has applied the FINAL and the retained voters are recoverable.';
  END IF;
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
  'membership_committed','confirmed',jsonb_build_object('shards',op.shard_ids));
 FOREACH g IN ARRAY op.shard_ids LOOP
  answer:=partdist.addr_exec(coord.hostname,coord.port,format('SELECT detail FROM shardpg.sync_replica_route(%s)',g))::jsonb;
  route:=answer->'route';
  IF route->>'partition_id' IS DISTINCT FROM g::text
     OR route->>'primary_node'=op.source_node::text
     OR route->'secondary_nodes' @> to_jsonb(ARRAY[op.source_node])
     OR NOT(route->>'primary_node'=op.target_node::text OR route->'secondary_nodes' @> to_jsonb(ARRAY[op.target_node])) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica routing confirmation does not match the switched members';
  END IF;
 END LOOP;
 -- The added physical copy still has its learner write fence. Release it
 -- through the normal table authorization and current-replica proof after
 -- the replacement configuration is final, never by dropping constraints
 -- here or changing the VACU setting. Unrelated active buckets keep their
 -- original onboarding authorization and need no new activation request.
 FOREACH g IN ARRAY op.shard_ids LOOP
  answer:=partdist.replica_move_activate(p_key,g);
  IF answer->>'state' IS DISTINCT FROM 'replica_active' OR answer->>'business_flow' IS DISTINCT FROM 'VACU' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica routing committed but target business activation remains unconfirmed',
    HINT='Preserve the source and repeat the same operation; do not release fences manually.';
  END IF;
 END LOOP;
 FOREACH g IN ARRAY op.shard_ids LOOP
  SELECT primary_node INTO STRICT leader FROM partdist.partition_map WHERE partition_id=g;
  IF partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_service_ready(%s)::text',g))
     IS DISTINCT FROM 'true' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('shard %s routed primary %s is still recovering',g,leader),
    HINT='Keep the existing operation and source storage. Retry after physical promotion finishes.';
  END IF;
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
  'route_committed','confirmed',jsonb_build_object('shards',op.shard_ids));
 step:='route_committed';detail:=jsonb_build_object('operation_key',p_key,'shards',op.shard_ids,
  'target_node',op.target_node,'removed_source',op.source_node,'source_storage_retained',true,'source_cleanup_allowed',false);RETURN NEXT;
END $fn$;
REVOKE ALL ON FUNCTION shardpg.switch_replica_move(text) FROM PUBLIC;
