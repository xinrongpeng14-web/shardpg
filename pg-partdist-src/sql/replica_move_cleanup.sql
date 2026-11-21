-- Cleanup is a separate, retryable stage after FINAL, route publication and
-- a normal target restart. A local SQL receipt is atomic with PostgreSQL's
-- physical relation drop. RLI and consensus history are deliberately retained.
CREATE TABLE IF NOT EXISTS partdist.replica_cleanup_receipt (
 group_id bigint NOT NULL,
 removal_request uuid NOT NULL,
 operation_key text NOT NULL,
 local_oid oid NOT NULL,
 relfilenode oid NOT NULL,
 local_incarnation jsonb NOT NULL,
 evidence jsonb NOT NULL,
 cleaned_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(group_id,removal_request),
 UNIQUE(operation_key,group_id)
);
REVOKE ALL ON partdist.replica_cleanup_receipt FROM PUBLIC;

-- Coordinator copy of an independently committed source cleanup receipt.
-- This is completion history, never authority to delete another replica.
-- Keeping the exact source identity/receipt permits observation after the
-- source endpoint is shut down and its node_map projection is retired.
CREATE TABLE IF NOT EXISTS partdist.replica_move_completion (
 operation_key text NOT NULL REFERENCES partdist.scale_operation(operation_key),
 group_id bigint NOT NULL, source_identity jsonb NOT NULL, target_identity jsonb NOT NULL,
 receipt jsonb NOT NULL, recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(operation_key,group_id)
);
REVOKE ALL ON partdist.replica_move_completion FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_move_record_cleanup(p_key text,p_group bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; intent partdist.replica_move_intent%ROWTYPE;
 old partdist.replica_move_completion%ROWTYPE; source jsonb; registered jsonb; target jsonb;
 receipt jsonb; answer jsonb; removal uuid;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id')
    OR current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='cleanup completion recording requires the durable coordinator';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 SELECT * INTO STRICT intent FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=p_group;
 SELECT change_id INTO STRICT removal FROM partdist.scale_operation_change
  WHERE operation_key=p_key AND group_id=p_group AND change_action='member_remove';
 IF op.operation_kind<>'move_replica' OR p_group<>ALL(op.shard_ids)
    OR op.confirmed_stage NOT IN ('route_committed','source_cleaned','complete') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup completion lacks the original confirmed migration';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity(op.source_node);
 target:=partdist.pg_raft_registered_node_identity(op.target_node);
 IF registered->>'state' IS DISTINCT FROM 'active'
    OR (target-'ledger_commit_index') IS DISTINCT FROM (intent.target_identity-'ledger_commit_index') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup receipt endpoint identity is not current';
 END IF;
 source:=partdist.node_exec(op.source_node,'SELECT partdist.pg_raft_node_identity_status()::text')::jsonb;
 IF source->>'state' IS DISTINCT FROM 'active' OR NOT(registered @> (source-'genesis')) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup receipt source differs from the registered incarnation';
 END IF;
 -- Re-enter the fixed idempotent C endpoint: it validates the original RLI,
 -- absent physical/catalog state and durable replay fence before replying.
 answer:=partdist.node_exec(op.source_node,format('SELECT partdist.cleanup_retired_replica(%L,%s,%L::uuid)::text',p_key,p_group,removal))::jsonb;
 receipt:=partdist.node_exec(op.source_node,format(
  'SELECT to_jsonb(r)::text FROM partdist.replica_cleanup_receipt r WHERE operation_key=%L AND group_id=%s AND removal_request=%L::uuid',p_key,p_group,removal))::jsonb;
 IF answer->>'state' IS DISTINCT FROM 'source_cleaned' OR answer->>'already_cleaned' IS DISTINCT FROM 'true'
    OR receipt->>'operation_key' IS DISTINCT FROM p_key OR receipt->>'group_id' IS DISTINCT FROM p_group::text
    OR receipt->>'removal_request' IS DISTINCT FROM removal::text
    OR receipt->'local_incarnation'->>'node_id' IS DISTINCT FROM op.source_node::text
    OR receipt->'local_incarnation'->>'state' IS DISTINCT FROM 'retired'
    OR receipt->'local_incarnation'->>'request_id' IS DISTINCT FROM removal::text
    OR receipt->'evidence'->>'source_node' IS DISTINCT FROM op.source_node::text
    OR receipt->'evidence'->>'target_node' IS DISTINCT FROM op.target_node::text
    OR receipt->'evidence'->>'removal_request' IS DISTINCT FROM removal::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source cleanup receipt does not confirm the original operation';
 END IF;
 PERFORM set_config('synchronous_commit','on',true);
 INSERT INTO partdist.replica_move_completion(operation_key,group_id,source_identity,target_identity,receipt)
 VALUES(p_key,p_group,registered-'ledger_commit_index',target-'ledger_commit_index',receipt) ON CONFLICT DO NOTHING;
 SELECT * INTO STRICT old FROM partdist.replica_move_completion WHERE operation_key=p_key AND group_id=p_group;
 IF old.source_identity IS DISTINCT FROM (registered-'ledger_commit_index')
    OR old.target_identity IS DISTINCT FROM (target-'ledger_commit_index') OR old.receipt IS DISTINCT FROM receipt THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='recorded cleanup completion conflicts with the original source receipt';
 END IF;
 RETURN to_jsonb(old);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_record_cleanup(text,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_move_completed(p_key text)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; g bigint; saved partdist.replica_move_completion%ROWTYPE;
 intent partdist.replica_move_intent%ROWTYPE; removal uuid; identity jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='migration completion observation requires the coordinator';
 END IF;
 SELECT * INTO op FROM partdist.scale_operation WHERE operation_key=p_key;
 IF NOT FOUND OR op.confirmed_stage<>'complete' THEN RETURN NULL; END IF;
 IF op.operation_kind<>'move_replica' OR cardinality(op.shard_ids)=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed operation is not a replica migration';
 END IF;
 FOREACH g IN ARRAY op.shard_ids LOOP
  SELECT * INTO STRICT saved FROM partdist.replica_move_completion WHERE operation_key=p_key AND group_id=g;
  SELECT * INTO STRICT intent FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=g;
  SELECT change_id INTO STRICT removal FROM partdist.scale_operation_change
   WHERE operation_key=p_key AND group_id=g AND change_action='member_remove';
  IF saved.target_identity IS DISTINCT FROM (intent.target_identity-'ledger_commit_index')
     OR saved.source_identity->>'node_id' IS DISTINCT FROM op.source_node::text
     OR saved.receipt->>'removal_request' IS DISTINCT FROM removal::text
     OR saved.receipt->>'operation_key' IS DISTINCT FROM p_key
     OR saved.receipt->>'group_id' IS DISTINCT FROM g::text THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='migration completion history is incomplete or inconsistent';
  END IF;
  identity:=partdist.pg_raft_registered_node_identity(op.source_node);
  IF (identity-ARRAY['state','last_index','last_term','ledger_commit_index']) IS DISTINCT FROM
     (saved.source_identity-ARRAY['state','last_index','last_term']) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed migration source identity was replaced';
  END IF;
 END LOOP;
 RETURN jsonb_build_object('operation_key',p_key,'source_node',op.source_node,'target_node',op.target_node,
  'shards',op.shard_ids,'source_relations_removed',true,'consensus_history_retained',true,'archival_parwal_retained',true,
  'historical_completion',true,'completed_retry',true,'source_probe_required',false,'current_target_health_checked',false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_completed(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_move_cleanup_evidence(
 p_key text,p_group bigint,p_removal uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; intent partdist.replica_move_intent%ROWTYPE;
 leader integer; proof jsonb; target jsonb; request jsonb; route record; registered jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica cleanup evidence requires the coordinator superuser';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 SELECT * INTO STRICT intent FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=p_group;
 IF op.operation_kind<>'move_replica' OR p_group<>ALL(op.shard_ids)
    OR op.confirmed_stage NOT IN ('route_committed','source_cleaned','complete')
    OR NOT EXISTS(SELECT 1 FROM partdist.scale_operation_change WHERE operation_key=p_key
       AND group_id=p_group AND change_action='member_remove' AND change_id=p_removal) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source cleanup lacks its original completed membership and routing operation';
 END IF;
 IF partdist.node_exec(op.target_node,'SELECT (partdist.node_recovery_ready() AND partdist.demux_is_ready())::text')::boolean IS DISTINCT FROM true THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source cleanup is waiting for target node recovery',
   HINT='Retain source storage and retry the same operation after target node recovery and WAL demux are ready.';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity(op.target_node);
 IF (registered-'ledger_commit_index') IS DISTINCT FROM (intent.target_identity-'ledger_commit_index') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup target identity differs from the prepared replica';
 END IF;
 leader:=partdist.group_leader_now(p_group,ARRAY[op.target_node]);
 IF leader IS NULL OR leader<=0 OR leader=op.source_node THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup cannot verify a retained data leader';
 END IF;
 IF leader=op.target_node THEN
  -- A migrated target may become leader during the move. Its voter check
  -- already verifies its complete local physical history at the same prefix.
  target:=partdist.node_exec(leader,format('SELECT partdist.replica_physical_status(%s,true)::text',p_group))::jsonb;
  proof:=target->'recovery_proof';
 ELSE
  proof:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_verify_replicas(%s)::text',p_group))::jsonb;
  target:=partdist.node_exec(op.target_node,format('SELECT partdist.replica_physical_status(%s)::text',p_group))::jsonb;
 END IF;
 request:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',p_group,p_removal))::jsonb;
 IF proof->>'state' IS DISTINCT FROM 'voting_replicas_verified'
    OR proof->>'phase' IS DISTINCT FROM 'stable'
    OR NOT(proof->'committed_voters' @> to_jsonb(ARRAY[op.target_node]))
    OR proof->'committed_voters' @> to_jsonb(ARRAY[op.source_node])
    OR proof->'learners' @> to_jsonb(ARRAY[op.source_node])
    OR request->>'state' IS DISTINCT FROM 'final_committed'
    OR request->>'origin_event' IS DISTINCT FROM '3'
    OR request->>'target_node' IS DISTINCT FROM op.source_node::text
    OR target->>'physical_ready' IS DISTINCT FROM 'true'
    OR target->'recovery_proof'->>'config_index' IS DISTINCT FROM proof->>'config_index'
    OR NOT EXISTS(SELECT 1 FROM partdist.replica_restart_evidence r
       WHERE r.operation_key=p_key AND r.group_id=p_group AND r.target_node=op.target_node
       AND r.state='restarted_observed'
       AND r.post_observation->>'local_oid'=target->>'local_oid'
       AND r.post_observation->>'registered_relfilenode'=target->>'registered_relfilenode'
       AND r.post_observation->'local_incarnation'->>'local_incarnation'=target->'local_incarnation'->>'local_incarnation'
       AND r.post_observation->'local_incarnation'->>'request_id'=target->'local_incarnation'->>'request_id') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup cannot confirm retained voting replicas, original FINAL or restarted target recovery',
   HINT='Preserve source storage and retry the same operation after the diagnosed recovery prerequisite is restored.';
 END IF;
 SELECT * INTO STRICT route FROM partdist.partition_map WHERE partition_id=p_group::oid;
 IF route.primary_node<>leader OR route.primary_term<>(proof->>'current_term')::bigint
    OR route.replica_generation<>(proof->>'generation')::bigint
    OR route.replica_config_index<>(proof->>'config_index')::bigint
    OR route.replica_config_term<>(proof->>'config_term')::bigint
    OR route.primary_node=op.source_node OR op.source_node=ANY(route.secondary_nodes)
    OR NOT(route.primary_node=op.target_node OR op.target_node=ANY(route.secondary_nodes))
    OR EXISTS(SELECT 1 FROM pg_dist_placement sp JOIN pg_dist_node n ON n.groupid=sp.groupid
       JOIN partdist.node_map m ON m.hostname=n.nodename AND m.port=n.nodeport
       WHERE sp.shardid=p_group AND m.node_id=op.source_node) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup route or Citus placement still references the source or an older configuration';
 END IF;
 -- The compact receipt records identity and the actual evidence coordinates;
 -- the evidence is checked again on every local cleanup attempt, not accepted
 -- from a client-provided JSON document.
 RETURN jsonb_build_object('operation_key',p_key,'group_id',p_group,'source_node',op.source_node,
  'target_node',op.target_node,'removal_request',p_removal,'removal_index',request->'final_index',
  'target_identity',registered,'generation',proof->'generation','config_index',proof->'config_index',
  'config_term',proof->'config_term',
  'verified_commit_index',proof->'verified_commit_index','target_physical_plsn',target->'recovery_proof'->'physical_plsn');
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_cleanup_evidence(text,bigint,uuid) FROM PUBLIC;

-- Identify the retired local relation before acquiring storage and relation
-- locks. This check cannot authorize deletion or return a recovery proof.
CREATE OR REPLACE FUNCTION partdist.replica_cleanup_lock_target(p_key text,p_group bigint,p_removal uuid)
RETURNS TABLE(local_oid oid,relfilenode oid,already_cleaned boolean,local_identity jsonb)
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false AS $fn$
DECLARE ident jsonb; life jsonb; old partdist.replica_cleanup_receipt%ROWTYPE;
 replica partdist.shard_identity%ROWTYPE;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR current_setting('fsync')<>'on' OR current_setting('shardpg.first_shard_coordinator')<>'on'
    OR EXISTS(SELECT 1 FROM pg_prepared_xacts) OR partdist.dtx_pending_count()<>0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='retired storage cleanup requires durable VACU configuration and no unresolved transactions';
 END IF;
 PERFORM set_config('synchronous_commit','on',true);
 PERFORM pg_advisory_xact_lock(1381190739,(p_group%2147483647)::integer);
 ident:=partdist.pg_raft_local_incarnation_status(p_group);
 life:=partdist.pg_raft_group_lifetime_status(p_group);
 IF ident->>'state' IS DISTINCT FROM 'retired'
    OR ident->>'request_id' IS DISTINCT FROM p_removal::text
    OR ident->>'authorization_group_id' IS DISTINCT FROM p_group::text
    OR ident->>'node_id' IS DISTINCT FROM current_setting('pg_raft.node_id')
    OR life->>'present' IS DISTINCT FROM 'false' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source storage is not independently retired or still has live group holders';
 END IF;
 SELECT * INTO old FROM partdist.replica_cleanup_receipt WHERE group_id=p_group AND removal_request=p_removal;
 IF FOUND THEN
  IF old.operation_key<>p_key OR old.local_incarnation IS DISTINCT FROM ident
     OR EXISTS(SELECT 1 FROM pg_class WHERE oid=old.local_oid)
     OR EXISTS(SELECT 1 FROM partdist.shard_identity WHERE global_shard_id=p_group)
     OR EXISTS(SELECT 1 FROM partdist.raft_group WHERE group_id=p_group)
     OR EXISTS(SELECT 1 FROM partdist.follower_partition_map WHERE global_shard_id=p_group) THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='completed source cleanup receipt conflicts with current local identity or storage';
  END IF;
  RETURN QUERY SELECT old.local_oid,old.relfilenode,true,ident;RETURN;
 END IF;
 SELECT * INTO STRICT replica FROM partdist.shard_identity WHERE global_shard_id=p_group;
 IF NOT EXISTS(SELECT 1 FROM pg_class c WHERE c.oid=replica.local_oid AND c.relfilenode=replica.relfilenode
     AND c.relname=replica.local_relname AND c.relkind='r' AND c.relpersistence='p') THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='retired source physical identity is missing without a committed cleanup receipt';
 END IF;
 RETURN QUERY SELECT replica.local_oid,replica.relfilenode,false,ident;
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_cleanup_lock_target(text,bigint,uuid) FROM PUBLIC;

-- The destructive path obtains full remote evidence after both local locks.
CREATE OR REPLACE FUNCTION partdist.replica_cleanup_local_check(p_key text,p_group bigint,p_removal uuid)
RETURNS TABLE(local_oid oid,relfilenode oid,already_cleaned boolean,evidence jsonb)
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false AS $fn$
DECLARE candidate record; ident jsonb; auth jsonb; coordinator integer;
BEGIN
 SELECT * INTO STRICT candidate FROM partdist.replica_cleanup_lock_target(p_key,p_group,p_removal);
 IF candidate.already_cleaned THEN
  RETURN QUERY SELECT candidate.local_oid,candidate.relfilenode,true,r.evidence
   FROM partdist.replica_cleanup_receipt r WHERE r.group_id=p_group AND r.removal_request=p_removal;
  RETURN;
 END IF;
 ident:=candidate.local_identity;
 coordinator:=current_setting('pg_raft.coordinator_node_id')::integer;
 auth:=partdist.node_exec(coordinator,format('SELECT partdist.replica_move_cleanup_evidence(%L,%s,%L::uuid)::text',p_key,p_group,p_removal))::jsonb;
 IF auth->>'operation_key' IS DISTINCT FROM p_key OR auth->>'group_id' IS DISTINCT FROM p_group::text
    OR auth->>'source_node' IS DISTINCT FROM current_setting('pg_raft.node_id')
    OR auth->>'removal_request' IS DISTINCT FROM p_removal::text
    OR auth->>'removal_index' IS DISTINCT FROM ident->>'authorization_index'
    OR auth->>'generation' IS DISTINCT FROM ident->>'group_generation' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source retirement and current coordinator cleanup evidence disagree';
 END IF;
 auth:=auth||jsonb_build_object('cleanup_fence',partdist.node_exec(coordinator,
  format('SELECT partdist.replica_cleanup_fence_current(%L,%s)::text',p_key,p_group))::jsonb);
 RETURN QUERY SELECT candidate.local_oid,candidate.relfilenode,false,auth;
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_cleanup_local_check(text,bigint,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.cleanup_retired_replica(text,bigint,uuid)
RETURNS jsonb AS '$libdir/pg_partdist','pg_partdist_cleanup_retired_replica'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.cleanup_retired_replica(text,bigint,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION shardpg.cleanup_replica_move(p_key text)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; g bigint; removal uuid; reply jsonb; retired jsonb; raw text; coord record;
 fence jsonb; data_leader integer;
 phase text:='preflight'; cause text; why text; remote_detail text; hint text;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 BEGIN
 IF NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica cleanup must connect to the coordinator';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,1);
 reply:=partdist.replica_move_completed(p_key);
 IF reply IS NOT NULL THEN step:='complete';detail:=reply;RETURN NEXT;RETURN; END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 SELECT hostname,port INTO STRICT coord FROM partdist.node_map
  WHERE node_id=current_setting('pg_raft.coordinator_node_id')::integer;
 IF op.operation_kind<>'move_replica' OR op.confirmed_stage NOT IN ('route_committed','source_cleaned','complete') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica cleanup requires the original completed membership and routing stages';
 END IF;
 FOREACH g IN ARRAY op.shard_ids LOOP
  phase:='retained_replica_verification';
  SELECT change_id INTO STRICT removal FROM partdist.scale_operation_change
   WHERE operation_key=p_key AND group_id=g AND change_action='member_remove';
  phase:='cleanup_fence_intent';
  fence:=partdist.addr_exec(coord.hostname,coord.port,format(
   'SELECT partdist.replica_cleanup_fence_prepare(%L,%s,%L::uuid)::text',p_key,g,removal))::jsonb;
  -- Recheck the current target before fencing the source, unless a previous
  -- attempt has already atomically committed its local deletion receipt.
  phase:='source_cleanup_receipt_lookup';
  raw:=partdist.node_exec(op.source_node,format('SELECT coalesce((SELECT to_jsonb(r)::text FROM partdist.replica_cleanup_receipt r WHERE group_id=%s AND removal_request=%L::uuid),''null'')',g,removal));
  IF raw IS NULL OR raw='null' THEN
   phase:='cleanup_fence_begin';
   data_leader:=partdist.group_leader_now(g,ARRAY[op.target_node]);
   reply:=partdist.node_exec(data_leader,format(
    'SELECT partdist.pg_raft_group_cleanup_fence_propose(%s,%L,false)::text',g,fence->>'payload'))::jsonb;
   IF reply->>'state' IS DISTINCT FROM 'fenced' THEN
    step:='cleanup_fence_pending';detail:=jsonb_build_object('operation_key',p_key,'group_id',g,
     'fence',reply,'retry_same_request',true,'source_storage_retained',true);RETURN NEXT;RETURN;
   END IF;
   -- A lost reply may have already retired this exact source incarnation.
   -- The pre-retirement proof is needed only while retirement is outstanding.
   -- The local C cleanup endpoint STILL obtains fresh coordinator quorum,
   -- target-recovery and route evidence before every physical DROP attempt.
   -- A retired RLI alone never authorizes deleting storage.
   phase:='source_incarnation_lookup';
   retired:=partdist.node_exec(op.source_node,format(
    'SELECT partdist.pg_raft_local_incarnation_status(%s)::text',g))::jsonb;
   IF retired->>'state' IS DISTINCT FROM 'retired'
      OR retired->>'status' IS DISTINCT FROM 'present'
      OR retired->>'group_id' IS DISTINCT FROM g::text
      OR retired->>'node_id' IS DISTINCT FROM op.source_node::text
      OR retired->>'authorization_group_id' IS DISTINCT FROM g::text
      OR retired->>'request_id' IS DISTINCT FROM removal::text THEN
    phase:='source_retirement_verification';
    PERFORM partdist.replica_move_cleanup_evidence(p_key,g,removal);
   END IF;
  END IF;
  PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
   'source_cleaned','unknown',jsonb_build_object('group_id',g,'removal_request',removal));
  phase:='source_retirement';
  reply:=partdist.node_exec(op.source_node,format('SELECT partdist.pg_raft_group_retire_removed(%s,%L::uuid)::text',g,removal))::jsonb;
  IF reply->>'state'='draining' THEN
   step:='source_draining';detail:=jsonb_build_object('operation_key',p_key,'group_id',g,'progress',reply,'retry_same_request',true);RETURN NEXT;RETURN;
  END IF;
  IF reply->>'state' IS DISTINCT FROM 'retired' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source retirement result is unknown; preserve storage and retry the original operation';
  END IF;
  phase:='source_storage_cleanup';
  reply:=partdist.node_exec(op.source_node,format('SELECT partdist.cleanup_retired_replica(%L,%s,%L::uuid)::text',p_key,g,removal))::jsonb;
  IF reply->>'state'='replay_draining' THEN
   step:='source_draining';detail:=jsonb_build_object('operation_key',p_key,'group_id',g,'progress',reply,'retry_same_request',true);RETURN NEXT;RETURN;
  END IF;
  IF reply->>'state' IS DISTINCT FROM 'source_cleaned' OR reply->>'group_id' IS DISTINCT FROM g::text THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source cleanup result is unknown; inspect the original receipt and retry without reinitializing';
  END IF;
  phase:='completion_receipt';
  reply:=partdist.addr_exec(coord.hostname,coord.port,
   format('SELECT partdist.replica_move_record_cleanup(%L,%s)::text',p_key,g))::jsonb;
  IF reply->>'operation_key' IS DISTINCT FROM p_key OR reply->>'group_id' IS DISTINCT FROM g::text THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='coordinator cleanup completion receipt is unknown; retain the source endpoint and retry';
  END IF;
  phase:='cleanup_fence_release';
  data_leader:=partdist.group_leader_now(g,ARRAY[op.target_node]);
  reply:=partdist.node_exec(data_leader,format(
   'SELECT partdist.pg_raft_group_cleanup_fence_propose(%s,%L,true)::text',g,fence->>'payload'))::jsonb;
  IF reply->>'state' IS DISTINCT FROM 'released' THEN
   step:='cleanup_release_pending';detail:=jsonb_build_object('operation_key',p_key,'group_id',g,
    'fence',reply,'source_cleaned',true,'retry_same_request',true);RETURN NEXT;RETURN;
  END IF;
 END LOOP;
 phase:='completion_journal';
 PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
  'source_cleaned','confirmed',jsonb_build_object('shards',op.shard_ids,'consensus_history_retained',true));
 PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
  'complete','confirmed',jsonb_build_object('shards',op.shard_ids,'consensus_history_retained',true));
 step:='complete';detail:=jsonb_build_object('operation_key',p_key,'source_node',op.source_node,
  'target_node',op.target_node,'shards',op.shard_ids,'source_relations_removed',true,
  'consensus_history_retained',true,'archival_parwal_retained',true);RETURN NEXT;
 EXCEPTION WHEN query_canceled OR OTHERS THEN
  GET STACKED DIAGNOSTICS cause=RETURNED_SQLSTATE,why=MESSAGE_TEXT,remote_detail=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
  -- Older Citus run-command wrappers report a remote error as P0001. Do
  -- not invent its lost remote SQLSTATE or infer rollback from that error.
  -- At this stage it means the original cleanup prerequisite/result remains
  -- unconfirmed; preserve the full message and exact phase for recovery.
  RAISE EXCEPTION USING ERRCODE=CASE WHEN cause='P0001' THEN '55000' ELSE cause END,
   MESSAGE=format('replica cleanup stopped at %s: %s',phase,why),
   DETAIL=jsonb_build_object('operation_key',p_key,'group_id',g,'removal_request',removal,
    'phase',phase,'wrapper_SQLSTATE',cause,'remote_detail',left(remote_detail,2000),
    'remote_outcome_may_be_committed',phase<>'preflight')::text,
   HINT=coalesce(nullif(hint,''),'Retain both replicas and all original request IDs. Restore the reported prerequisite and retry the same cleanup key; a timeout or lost reply does not prove rollback.');
 END;
END $fn$;
REVOKE ALL ON FUNCTION shardpg.cleanup_replica_move(text) FROM PUBLIC;
