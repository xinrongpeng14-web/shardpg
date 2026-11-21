-- Observations for the final table-activation step; no DDL or voting changes.
-- Citus maintenance RPC otherwise retains only the primary error string.
-- Keep SQLSTATE/detail/hint in a fixed result envelope so orchestration can
-- distinguish retryable readiness from corruption or compatibility failures.
CREATE OR REPLACE FUNCTION partdist.replica_verification_report(p_group bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_replica_verification_report'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.replica_verification_report(bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_readiness(p_table regclass)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE
 op partdist.shardpg_onboarding_operation%ROWTYPE;
 sh record; endpoint record; participant record; voter integer;
 proof jsonb; expected jsonb; observed jsonb; ident jsonb; registered jsonb;
 shards jsonb := '[]'::jsonb; members jsonb; raw text; participants integer; pending bigint;
 physical_name text; table_name text;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='table activation readiness requires the coordinator superuser';
 END IF;
 IF current_setting('shardpg.first_shard_coordinator')<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table activation requires the VACU first-shard transaction flow';
 END IF;
 SELECT * INTO op FROM partdist.shardpg_onboarding_operation WHERE table_oid=p_table;
 IF NOT FOUND OR op.cluster_uuid::text IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR NOT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                  WHERE c.oid=p_table AND c.relfilenode=op.table_relfilenode AND c.relname=op.table_name
                    AND n.nspname=op.table_schema AND c.relkind='r' AND c.relpersistence='p') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table onboarding identity is missing or changed',
   HINT='Preserve the original table and operation UUID. Do not recreate a table to reuse old allocation history.';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=p_table AND conname='shardpg_onboarding_write_fence'
                AND contype='c' AND NOT convalidated AND pg_get_expr(conbin,conrelid)='false') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table onboarding write fence is not intact';
 END IF;
 IF EXISTS(SELECT 1 FROM pg_prepared_xacts) OR
    EXISTS(SELECT 1 FROM partdist.shardpg_onboarding_shard WHERE operation_id=op.operation_id
            AND (stage<>'placement_admitted' OR outcome<>'confirmed')) OR
    NOT EXISTS(SELECT 1 FROM partdist.shardpg_onboarding_shard WHERE operation_id=op.operation_id) OR
    EXISTS((SELECT shardid FROM pg_dist_shard WHERE logicalrelid=p_table EXCEPT
            SELECT shard_id FROM partdist.shardpg_onboarding_shard WHERE operation_id=op.operation_id)
           UNION ALL
           (SELECT shard_id FROM partdist.shardpg_onboarding_shard WHERE operation_id=op.operation_id EXCEPT
            SELECT shardid FROM pg_dist_shard WHERE logicalrelid=p_table)) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='initial admission, shard set or transaction cleanup is incomplete';
 END IF;
 table_name:=format('%I.%I',op.table_schema,op.table_name);
 FOR sh IN SELECT shard_id FROM partdist.shardpg_onboarding_shard WHERE operation_id=op.operation_id ORDER BY shard_id LOOP
  SELECT n.* INTO endpoint FROM partdist.partition_map m JOIN partdist.node_map n ON n.node_id=m.primary_node
   WHERE m.partition_id=sh.shard_id::oid AND n.status='active';
  IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('shard %s has no active primary address',sh.shard_id); END IF;
  -- This source endpoint independently authenticates and verifies every
  -- current voting replica at one fixed committed term/configuration/prefix.
  proof:=partdist.addr_exec(endpoint.hostname,endpoint.port,
    format('SELECT partdist.replica_verification_report(%s)::text',sh.shard_id))::jsonb;
  IF proof->>'state'='verification_failed' THEN
   RAISE EXCEPTION USING ERRCODE=proof->>'sqlstate',MESSAGE=format('shard %s replica verification: %s',sh.shard_id,proof->>'message'),
    DETAIL=coalesce(proof->>'detail','No remote detail'),HINT=coalesce(nullif(proof->>'hint',''),'Restore the reported stage and retry the original operation.');
  END IF;
  IF proof->>'state' IS DISTINCT FROM 'voting_replicas_verified' OR proof->>'role'<>'leader'
     OR proof->>'local_node' IS DISTINCT FROM endpoint.node_id::text
     OR proof->>'cluster_uuid' IS DISTINCT FROM op.cluster_uuid::text
     OR proof->>'group_id' IS DISTINCT FROM sh.shard_id::text
     OR proof->>'phase'<>'stable' OR proof->'learners'<>'[]'::jsonb
     OR jsonb_array_length(proof->'committed_voters')<>op.requested_replicas+1 THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('shard %s does not have the requested physically verified voting replicas',sh.shard_id),
    DETAIL=format('requested_followers=%s observation=%s',op.requested_replicas,proof),
    HINT='Complete learner admission and JOINT/FINAL with the original request UUIDs, then retry.';
  END IF;
  SELECT coalesce(jsonb_agg(v::integer ORDER BY v::integer),'[]'::jsonb) INTO members
   FROM jsonb_array_elements_text(proof->'committed_voters') x(v) WHERE v<>proof->>'local_node';
  expected:=jsonb_build_object('primary_node',(proof->>'local_node')::integer,
    'primary_term',(proof->>'current_term')::bigint,'secondary_nodes',members,
    'replica_generation',(proof->>'generation')::bigint,'replica_config_index',(proof->>'config_index')::bigint,
    'replica_config_term',(proof->>'config_term')::bigint,'replica_primary_term',(proof->>'current_term')::bigint);
  participants:=0;
  FOR participant IN SELECT nodename,nodeport FROM pg_dist_node WHERE isactive AND hasmetadata AND noderole='primary' ORDER BY nodeid LOOP
   participants:=participants+1;
   observed:=partdist.addr_exec(participant.nodename,participant.nodeport,format(
    'SELECT jsonb_build_object(''primary_node'',primary_node,''primary_term'',primary_term,''secondary_nodes'',secondary_nodes,'
    '''replica_generation'',replica_generation,''replica_config_index'',replica_config_index,''replica_config_term'',replica_config_term,'
    '''replica_primary_term'',replica_primary_term)::text FROM partdist.partition_map WHERE partition_id=%s::oid',sh.shard_id))::jsonb;
   IF observed IS DISTINCT FROM expected THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('shard %s replica route is not current at %s:%s',sh.shard_id,participant.nodename,participant.nodeport),
     HINT='Run SELECT * FROM shardpg.sync_replica_route(group_id) on the coordinator, then retry the readiness check.';
   END IF;
   raw:=partdist.addr_exec(participant.nodename,participant.nodeport,format(
    'SELECT (count(*)=1 AND bool_and(n.nodename=%L AND n.nodeport=%s AND n.isactive AND n.noderole=''primary''))::text '
    'FROM pg_dist_placement p JOIN pg_dist_node n ON n.groupid=p.groupid WHERE p.shardid=%s AND p.shardstate=1',endpoint.hostname,endpoint.port,sh.shard_id));
   IF raw IS DISTINCT FROM 'true' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('shard %s Citus placement differs from the verified primary at %s:%s',sh.shard_id,participant.nodename,participant.nodeport);
   END IF;
   raw:=partdist.addr_exec(participant.nodename,participant.nodeport,'SELECT count(*)::text FROM pg_prepared_xacts');
   pending:=raw::bigint;
   IF pending IS NULL OR pending<>0 THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('unresolved prepared transactions at %s:%s prevent table activation',participant.nodename,participant.nodeport),
     HINT='Resolve transactions through their VACU decisions; do not guess COMMIT or ROLLBACK from a management timeout.';
   END IF;
  END LOOP;
  IF participants=0 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='no active Citus metadata participants'; END IF;
  -- New members must remain the identities committed to the control ledger.
  FOR voter IN SELECT v::integer FROM jsonb_array_elements_text(proof->'committed_voters') x(v) LOOP
   registered:=partdist.pg_raft_registered_node_identity(voter);
   ident:=partdist.node_exec(voter,'SELECT partdist.pg_raft_node_identity_status()::text')::jsonb;
   IF registered->>'state' IS DISTINCT FROM 'active' OR ident->>'state' IS DISTINCT FROM 'active'
      OR ident->>'node_id' IS DISTINCT FROM voter::text OR ident->>'cluster_uuid' IS DISTINCT FROM op.cluster_uuid::text
      OR ident->>'system_identifier' IS DISTINCT FROM registered->>'system_identifier'
      OR ident->>'incarnation' IS DISTINCT FROM registered->>'incarnation' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('voting replica %s identity changed during activation readiness',voter);
   END IF;
  END LOOP;
  observed:=partdist.addr_exec(endpoint.hostname,endpoint.port,format('SELECT partdist.pg_raft_membership_status(%s)::text',sh.shard_id))::jsonb;
  -- The native verifier adds recovery evidence to the exact membership image.
  -- Require that evidence and bind its index to the still-applied prefix.
  -- The remaining JSON must match exactly, including the complete voter arrays.
  IF proof->'local_recovery_verified' IS DISTINCT FROM 'true'::jsonb
     OR proof->'baseline_incarnation_verified' IS DISTINCT FROM 'true'::jsonb
     OR proof->'rdl_config_verified' IS DISTINCT FROM 'true'::jsonb
     OR proof->'source_cleanup_allowed' IS DISTINCT FROM 'false'::jsonb
     OR coalesce((proof->>'verified_commit_term')::bigint,0)<=0
     OR coalesce((proof->>'verified_commit_index')::bigint,0)<=0
     OR coalesce((proof->>'physical_plsn')::bigint,-1)<0
     OR proof->'verified_commit_index' IS DISTINCT FROM observed->'last_applied'
     OR proof->'verified_commit_index' IS DISTINCT FROM observed->'last_log_index'
     OR proof->'verified_commit_index' IS DISTINCT FROM observed->'journal_commit_index'
     OR observed IS DISTINCT FROM (proof-ARRAY['state','physical_plsn','verified_commit_index',
          'verified_commit_term','source_cleanup_allowed','local_recovery_verified',
          'baseline_incarnation_verified','rdl_config_verified']) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('shard %s changed during table readiness verification',sh.shard_id),
    HINT='Wait for leader recovery, apply and metadata reconciliation, then retry. No write fence has been removed.';
  END IF;
  shards:=shards||jsonb_build_array(jsonb_build_object('group_id',sh.shard_id,'proof',proof,'route',expected));
 END LOOP;
 RETURN jsonb_build_object('state','table_replicas_verified','operation_id',op.operation_id,
   'table',table_name,'cluster_uuid',op.cluster_uuid,'requested_followers',op.requested_replicas,
   'shards',shards,'write_fence_removed',false,'source_cleanup_allowed',false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_readiness(regclass) FROM PUBLIC;
