-- Durable removal intent. This journal records progress; voting authority
-- still comes exclusively from the committed control RDL and local RLI seal.
CREATE TABLE IF NOT EXISTS partdist.node_removal_intent (
 operation_key text PRIMARY KEY REFERENCES partdist.scale_operation(operation_key),
 identity jsonb NOT NULL,
 hostname text NOT NULL,
 port integer NOT NULL CHECK (port BETWEEN 1 AND 65535),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON partdist.node_removal_intent FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.node_removal_reserve(p_key text,p_identity jsonb,p_host text,p_port integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE old partdist.node_removal_intent%ROWTYPE; registered jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node removal intent requires the coordinator superuser';
 END IF;
 IF p_identity IS NULL OR jsonb_typeof(p_identity)<>'object'
    OR (SELECT count(*) FROM jsonb_object_keys(p_identity))<>4
    OR NOT(p_identity ?& ARRAY['cluster_uuid','node_id','system_identifier','incarnation'])
    OR p_identity->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR p_identity->>'node_id'=current_setting('pg_raft.coordinator_node_id')
    OR p_host IS NULL OR p_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
    OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535
    OR NOT EXISTS(SELECT 1 FROM partdist.scale_operation o WHERE o.operation_key=p_key
      AND o.operation_kind='remove_node' AND o.target_node=(p_identity->>'node_id')::integer)
    OR p_key IS DISTINCT FROM format('remove:%s:%s:%s',p_identity->>'cluster_uuid',p_identity->>'node_id',p_identity->>'incarnation') THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='node removal intent does not match the original identity and scale operation';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity((p_identity->>'node_id')::integer);
 IF registered IS NULL OR registered->>'state' NOT IN ('active','retired')
    OR registered->>'hostname' IS DISTINCT FROM p_host OR registered->>'port' IS DISTINCT FROM p_port::text
    OR NOT(registered @> p_identity) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node removal endpoint or incarnation differs from committed history';
 END IF;
 IF current_setting('fsync')<>'on' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node removal journal requires fsync'; END IF;
 PERFORM set_config('synchronous_commit','on',true);
 SELECT * INTO old FROM partdist.node_removal_intent WHERE operation_key=p_key;
 IF NOT FOUND AND registered->>'state'<>'active' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='retired identity has no original removal intent; preserve history and investigate';
 END IF;
 INSERT INTO partdist.node_removal_intent(operation_key,identity,hostname,port)
 VALUES(p_key,p_identity,p_host,p_port) ON CONFLICT DO NOTHING;
 SELECT * INTO STRICT old FROM partdist.node_removal_intent WHERE operation_key=p_key;
 IF old.identity IS DISTINCT FROM p_identity OR old.hostname<>p_host OR old.port<>p_port THEN
  RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='node removal retry changed its identity or endpoint';
 END IF;
 RETURN to_jsonb(old);
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_reserve(text,jsonb,text,integer) FROM PUBLIC;

-- Inspect real recovered configurations, including pending JOINT/learners.
-- Catalog members alone cannot prove that a target has left every data group.
CREATE OR REPLACE FUNCTION partdist.node_removal_cluster_observation(p_target integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE g bigint; m jsonb; local_identity jsonb; lifetime jsonb; endpoint_identity jsonb; groups jsonb:='[]'; blockers jsonb:='[]';
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node removal observation requires superuser';
 END IF;
 FOR g IN SELECT id FROM (
    SELECT group_id::bigint id FROM partdist.raft_group WHERE group_id>0
    UNION SELECT global_shard_id::bigint FROM partdist.shard_identity
    UNION SELECT group_id::bigint FROM partdist.pg_raft_group_status() WHERE group_id>0
   ) all_groups ORDER BY id LOOP
  -- Independently admitted groups may have no legacy raft_group SQL row.
  -- Conversely an archived, locally retired group may retain its shard
  -- identity until cleanup. Its durable RLI seal, not a missing catalog row,
  -- explains why it can no longer vote. Corrupt/missing history still errors.
  local_identity:=partdist.pg_raft_local_incarnation_status(g);
  IF local_identity->>'state'='retired' THEN
   lifetime:=partdist.pg_raft_group_lifetime_status(g);
   IF lifetime->>'present' IS DISTINCT FROM 'false' THEN
    blockers:=blockers||jsonb_build_array(jsonb_build_object('group_id',g,'reason','retired_group_still_live','lifetime',lifetime));
   END IF;
   groups:=groups||jsonb_build_array(jsonb_build_object('group_id',g,'locally_retired',true));
   CONTINUE;
  END IF;
  m:=partdist.pg_raft_membership_status(g);
  IF m IS NULL OR m->>'source' IS DISTINCT FROM 'durable_config_journal'
     OR m->>'phase' IS DISTINCT FROM 'stable'
     OR m->'committed_voters' @> to_jsonb(ARRAY[p_target])
     OR m->'learners' @> to_jsonb(ARRAY[p_target])
     OR m->'effective_old_voters' @> to_jsonb(ARRAY[p_target])
     OR m->'effective_new_voters' @> to_jsonb(ARRAY[p_target])
     OR m->'effective_learners' @> to_jsonb(ARRAY[p_target]) THEN
   blockers:=blockers||jsonb_build_array(jsonb_build_object('group_id',g,'membership',m));
  END IF;
  groups:=groups||jsonb_build_array(jsonb_build_object('group_id',g,'config_index',m->'config_index'));
 END LOOP;
 -- A locally sealed removal target must never regain peer credentials just
 -- to pass administrative preflight. Its immutable drain seal is the proper
 -- identity source for resuming this exact removal, not active membership.
 IF p_target=current_setting('pg_raft.node_id')::integer THEN
  endpoint_identity:=partdist.pg_raft_node_retirement_status();
 END IF;
 IF endpoint_identity IS NULL OR endpoint_identity->>'state'<>'retired' THEN
  endpoint_identity:=partdist.pg_raft_node_identity_status();
 END IF;
 RETURN jsonb_build_object('identity',endpoint_identity,
  'data_groups',groups,'membership_blockers',blockers,
  'routes',(SELECT count(*) FROM partdist.partition_map WHERE primary_node=p_target OR p_target=ANY(secondary_nodes)),
  'placements',(SELECT count(*) FROM pg_dist_placement p JOIN pg_dist_node n ON n.groupid=p.groupid
     JOIN partdist.node_map a ON a.hostname=n.nodename AND a.port=n.nodeport WHERE a.node_id=p_target),
  'prepared',(SELECT count(*) FROM pg_prepared_xacts),'pending',partdist.dtx_pending_count(),
  'coordinator_pending',(SELECT count(*) FROM partdist.dtx_coord_tx));
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_cluster_observation(integer) FROM PUBLIC;

-- Fixed requests on the actual control leader. Repeating a request observes
-- its original UUID after either an answer or an unknown transport outcome.
CREATE OR REPLACE FUNCTION partdist.node_removal_member_request(p_key text,p_final boolean)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; intent partdist.node_removal_intent%ROWTYPE;
 leader integer; change uuid; command text; answer jsonb; raw text;
 cause text; why text; remote_detail text; hint text;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node removal requires the coordinator superuser';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 SELECT * INTO STRICT intent FROM partdist.node_removal_intent WHERE operation_key=p_key;
 IF op.operation_kind<>'remove_node' OR op.confirmed_stage NOT IN ('drained','membership_committed','citus_removed','complete')
    OR intent.identity->>'node_id' IS DISTINCT FROM op.target_node::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='control removal lacks the original drained node intent';
 END IF;
 change:=partdist.scale_operation_change_id_remote(p_key,0,'member_remove');
 leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
 IF coalesce(leader,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node removal paused: control leader unavailable',HINT='Restore quorum and repeat the same endpoint; retain the original request UUID.';
 END IF;
 command:=CASE WHEN p_final THEN format('SELECT partdist.pg_raft_control_finalize(%L::uuid)::text',change)
  ELSE format('SELECT partdist.pg_raft_control_remove_voter(%s,%L::uuid)::text',op.target_node,change) END;
 PERFORM partdist.scale_operation_note_remote(p_key,'remove_node',NULL,op.target_node,'{}',
  'membership_committed','unknown',jsonb_build_object('request_id',change,'final',p_final));
 BEGIN
  raw:=partdist.node_exec(leader,command);
 EXCEPTION WHEN OTHERS THEN
  GET STACKED DIAGNOSTICS cause=RETURNED_SQLSTATE,why=MESSAGE_TEXT,remote_detail=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
 END;
 -- A removed leader may already have stepped down. Observe through the new
 -- leader when known; otherwise retain the unknown result for a later retry.
 leader:=coalesce(nullif((partdist.pg_raft_membership_status(0)->>'leader_node')::integer,0),leader);
 BEGIN
  answer:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_control_membership_request_status(%L::uuid)::text',change))::jsonb;
 EXCEPTION WHEN OTHERS THEN answer:=NULL;
 END;
 IF answer->>'target_node' IS DISTINCT FROM op.target_node::text OR answer->>'origin_event' IS DISTINCT FROM '3'
    OR answer->>'state' IS NULL
    OR (p_final AND answer->>'state'<>'final_committed')
    OR (NOT p_final AND answer->>'state' NOT IN ('joint_committed','final_committed')) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='control removal is pending or its result is unknown',
   DETAIL=jsonb_build_object('operation_key',p_key,'request_id',change,'leader',leader,'observed',answer,
    'SQLSTATE',cause,'message',left(why,800),'detail',left(remote_detail,1000),'hint',left(hint,800))::text,
   HINT='Restore the diagnosed prerequisite and retry this same operation. A timeout does not authorize metadata removal.';
 END IF;
 RETURN answer||jsonb_build_object('request_id',change);
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_member_request(text,boolean) FROM PUBLIC;

-- A local projection may be removed only after its node incarnation is
-- revoked in committed RDL. All surviving nodes apply this independently;
-- the retired endpoint retains its sealed history for diagnosis.
CREATE OR REPLACE FUNCTION partdist.reconcile_retired_node_address(p_identity jsonb,p_host text,p_port integer)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE registered jsonb; node integer:=(p_identity->>'node_id')::integer; m jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='retired address reconciliation requires superuser';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity(node);m:=partdist.pg_raft_membership_status(0);
 IF node=current_setting('pg_raft.coordinator_node_id')::integer
    OR registered->>'state' IS DISTINCT FROM 'retired' OR NOT(registered @> p_identity)
    OR registered->>'hostname' IS DISTINCT FROM p_host OR registered->>'port' IS DISTINCT FROM p_port::text
    OR m->>'phase' IS DISTINCT FROM 'stable' OR m->'committed_voters' @> to_jsonb(ARRAY[node])
    OR m->'learners' @> to_jsonb(ARRAY[node]) OR m->'effective_old_voters' @> to_jsonb(ARRAY[node])
    OR m->'effective_new_voters' @> to_jsonb(ARRAY[node]) OR m->'effective_learners' @> to_jsonb(ARRAY[node])
    OR EXISTS(SELECT 1 FROM pg_dist_node WHERE nodename=p_host AND nodeport=p_port)
    OR EXISTS(SELECT 1 FROM partdist.partition_map WHERE primary_node=node OR node=ANY(secondary_nodes))
    OR EXISTS(SELECT 1 FROM partdist.node_map WHERE node_id=node AND (hostname<>p_host OR port<>p_port)) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='retired address still has live configuration, Citus registration, route or a different identity';
 END IF;
 PERFORM set_config('synchronous_commit','on',true);
 DELETE FROM partdist.node_map WHERE node_id=node AND hostname=p_host AND port=p_port;
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.reconcile_retired_node_address(jsonb,text,integer) FROM PUBLIC;

-- Called before the only permitted Citus native-commit removal. A receipt
-- from an arbitrary endpoint or a coordinator journal row is not authority.
CREATE OR REPLACE FUNCTION partdist.node_removal_metadata_guard(p_identity jsonb,p_host text,p_port integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE intent partdist.node_removal_intent%ROWTYPE; node integer:=(p_identity->>'node_id')::integer;
 registered jsonb; members jsonb; request jsonb; receipt jsonb; change uuid; leader integer;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node metadata removal requires the coordinator superuser';
 END IF;
 SELECT * INTO STRICT intent FROM partdist.node_removal_intent
  WHERE operation_key=format('remove:%s:%s:%s',p_identity->>'cluster_uuid',node,p_identity->>'incarnation');
 IF intent.identity IS DISTINCT FROM p_identity OR intent.hostname<>p_host OR intent.port<>p_port
    OR node=current_setting('pg_raft.coordinator_node_id')::integer THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata removal differs from its original node intent';
 END IF;
 SELECT change_id INTO STRICT change FROM partdist.scale_operation_change
  WHERE operation_key=intent.operation_key AND group_id=0 AND change_action='member_remove';
 registered:=partdist.pg_raft_registered_node_identity(node);members:=partdist.pg_raft_membership_status(0);
 IF registered->>'state' IS DISTINCT FROM 'retired' OR NOT(registered @> p_identity)
    OR registered->>'hostname' IS DISTINCT FROM p_host OR registered->>'port' IS DISTINCT FROM p_port::text
    OR members->>'phase' IS DISTINCT FROM 'stable' OR members->'committed_voters' @> to_jsonb(ARRAY[node])
    OR members->'learners' @> to_jsonb(ARRAY[node]) OR members->'effective_old_voters' @> to_jsonb(ARRAY[node])
    OR members->'effective_new_voters' @> to_jsonb(ARRAY[node]) OR members->'effective_learners' @> to_jsonb(ARRAY[node]) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata removal lacks committed identity retirement and stable control exclusion';
 END IF;
 leader:=(members->>'leader_node')::integer;
 request:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_control_membership_request_status(%L::uuid)::text',change))::jsonb;
 receipt:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_node_retirement_status()::text')::jsonb;
 IF request->>'state' IS DISTINCT FROM 'final_committed' OR request->>'origin_event' IS DISTINCT FROM '3'
    OR request->>'target_node' IS DISTINCT FROM node::text
    OR receipt->>'state' IS DISTINCT FROM 'retired' OR NOT(receipt @> p_identity)
    OR receipt->>'removal_request' IS DISTINCT FROM change::text
    OR receipt->>'final_index' IS DISTINCT FROM request->>'final_index'
    OR receipt->>'history_retained' IS DISTINCT FROM 'true'
    OR EXISTS(SELECT 1 FROM partdist.partition_map WHERE primary_node=node OR node=ANY(secondary_nodes))
    OR EXISTS(SELECT 1 FROM pg_dist_placement p JOIN pg_dist_node n ON n.groupid=p.groupid WHERE n.nodename=p_host AND n.nodeport=p_port)
    OR EXISTS(SELECT 1 FROM pg_prepared_xacts) OR partdist.dtx_pending_count()<>0
    OR EXISTS(SELECT 1 FROM partdist.dtx_coord_tx) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata removal cannot confirm the original FINAL, durable node seal, empty routes and resolved transactions';
 END IF;
 RETURN receipt;
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_metadata_guard(jsonb,text,integer) FROM PUBLIC;

-- A completed retry must remain observable after the retired service is
-- stopped. Revalidate the immutable intent against local committed RNI and
-- the original control FINAL; no connection to the removed endpoint grants
-- authority here, and no new side effect is performed.
CREATE OR REPLACE FUNCTION partdist.node_removal_completed(p_key text)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; intent partdist.node_removal_intent%ROWTYPE;
 registered jsonb; members jsonb; request jsonb; change uuid;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node removal completion observation requires the coordinator superuser';
 END IF;
 SELECT * INTO op FROM partdist.scale_operation WHERE operation_key=p_key;
 IF NOT FOUND OR op.operation_kind<>'remove_node' OR op.confirmed_stage<>'complete' THEN RETURN NULL; END IF;
 SELECT * INTO STRICT intent FROM partdist.node_removal_intent WHERE operation_key=p_key;
 SELECT change_id INTO STRICT change FROM partdist.scale_operation_change
  WHERE operation_key=p_key AND group_id=0 AND change_action='member_remove';
 registered:=partdist.pg_raft_registered_node_identity(op.target_node);
 members:=partdist.pg_raft_membership_status(0);
 request:=partdist.pg_raft_control_membership_request_status(change);
 IF registered->>'state' IS DISTINCT FROM 'retired' OR NOT(registered @> intent.identity)
    OR intent.identity->>'node_id' IS DISTINCT FROM op.target_node::text
    OR registered->>'hostname' IS DISTINCT FROM intent.hostname OR registered->>'port' IS DISTINCT FROM intent.port::text
    OR members->>'phase' IS DISTINCT FROM 'stable'
    OR members->'committed_voters' @> to_jsonb(ARRAY[op.target_node])
    OR members->'learners' @> to_jsonb(ARRAY[op.target_node])
    OR members->'effective_old_voters' @> to_jsonb(ARRAY[op.target_node])
    OR members->'effective_new_voters' @> to_jsonb(ARRAY[op.target_node])
    OR members->'effective_learners' @> to_jsonb(ARRAY[op.target_node])
    OR request->>'state' IS DISTINCT FROM 'final_committed'
    OR request->>'target_node' IS DISTINCT FROM op.target_node::text
    OR request->>'origin_event' IS DISTINCT FROM '3'
    OR EXISTS(SELECT 1 FROM partdist.node_map WHERE node_id=op.target_node OR (hostname=intent.hostname AND port=intent.port))
    OR EXISTS(SELECT 1 FROM pg_dist_node WHERE nodename=intent.hostname AND nodeport=intent.port)
    OR EXISTS(SELECT 1 FROM partdist.partition_map WHERE primary_node=op.target_node OR op.target_node=ANY(secondary_nodes)) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed node removal conflicts with current committed identity, configuration or metadata',
   DETAIL=jsonb_build_object('operation_key',p_key,'request_id',change,'registered_identity',registered,'original_request',request)::text,
   HINT='Preserve the original completed record. Investigate the mismatched projection or reused identity; do not initialize or remove this endpoint again.';
 END IF;
 RETURN jsonb_build_object('state','complete','operation_key',p_key,'node_id',op.target_node,'request_id',change,
  'history_retained',true,'retired_endpoint_sealed',true,'completed_retry',true,'target_probe_required',false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_completed(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.node_removal_completed_endpoint(p_host text,p_port integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE key text; answer jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node removal completion observation requires the coordinator';
 END IF;
 IF p_host IS NULL OR p_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
    OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='invalid node removal completion endpoint';
 END IF;
 SELECT operation_key INTO key FROM partdist.node_removal_intent
  WHERE hostname=p_host AND port=p_port ORDER BY created_at DESC LIMIT 1;
 IF key IS NULL THEN RETURN NULL; END IF;
 answer:=partdist.node_removal_completed(key);
 IF answer IS NULL THEN RETURN NULL; END IF;
 RETURN answer||jsonb_build_object('hostname',p_host,'port',p_port);
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_completed_endpoint(text,integer) FROM PUBLIC;

-- Observations explain every blocker; they never replace the fresh checks
-- inside remove_node. Retired history with a matching cleanup receipt must
-- remain on disk, so a nonzero file count alone is not a drain failure.
CREATE OR REPLACE FUNCTION shardpg.remove_node_check(p_host text,p_port integer)
RETURNS TABLE(check_name text,ok boolean,detail text)
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE node integer; key text; n bigint; peer record; storage jsonb; observation jsonb;
 why text; registered jsonb; peer_identity jsonb; expected jsonb; unfinished jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RETURN QUERY SELECT 'coordinator',false,'connect as superuser to the configured Citus coordinator';RETURN;
 END IF;
 IF p_host IS NULL OR p_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
    OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535 THEN
  RETURN QUERY SELECT 'target',false,'invalid DNS/IPv4 endpoint or port';RETURN;
 END IF;
 SELECT count(*),min(node_id) INTO n,node FROM partdist.node_map WHERE hostname=p_host AND port=p_port;
 RETURN QUERY SELECT 'unique_endpoint',n=1,format('%s matching node_map entries; an absent endpoint requires its original completed removal record',n);
 IF n<>1 THEN RETURN QUERY SELECT 'target',false,'target registration unavailable; inspect original removal status, do not initialize or delete metadata';RETURN; END IF;
 RETURN QUERY SELECT 'target',node<>current_setting('pg_raft.coordinator_node_id')::integer,
  format('node %s at %s:%s; only workers may be removed',node,p_host,p_port);
 registered:=partdist.pg_raft_registered_node_identity(node);
 key:=format('remove:%s:%s:%s',registered->>'cluster_uuid',node,registered->>'incarnation');
 SELECT count(*) INTO n FROM pg_dist_node WHERE nodename=p_host AND nodeport=p_port;
 RETURN QUERY SELECT 'citus_registration',n=1 OR (n=0 AND EXISTS(SELECT 1 FROM partdist.node_removal_intent WHERE operation_key=key)),
  format('%s matching Citus registrations; absence requires an original removal intent',n);
 SELECT count(*) INTO n FROM partdist.partition_map WHERE primary_node=node OR node=ANY(secondary_nodes);
 RETURN QUERY SELECT 'registered_shards',n=0,format('%s routes still name this node; finish their original replica moves',n);
 SELECT count(*) INTO n FROM pg_dist_placement p JOIN pg_dist_node d ON d.groupid=p.groupid
  WHERE d.nodename=p_host AND d.nodeport=p_port;
 RETURN QUERY SELECT 'citus_placements',n=0,format('%s Citus placements still name this node',n);
 SELECT coalesce(max(total),0),coalesce(jsonb_agg(to_jsonb(r)-'total' ORDER BY operation_key),'[]'::jsonb)
 INTO n,unfinished
 FROM (SELECT operation_key,operation_kind,confirmed_stage,attempted_stage,outcome,count(*) OVER () AS total
       FROM partdist.scale_operation
       WHERE (source_node=node OR target_node=node) AND operation_key<>key AND confirmed_stage<>'complete'
       ORDER BY operation_key LIMIT 12) r;
 RETURN QUERY SELECT 'unfinished_scale_operations',n=0,
  CASE WHEN n=0 THEN 'No unfinished requests for this node.'
       ELSE format('%s unfinished requests. Inspect operation-status by original key, then resume the recorded add, move or removal before draining. First 12: %s',n,unfinished)
  END;
 SELECT count(*) INTO n FROM partdist.control_proposal_intent
  WHERE operation_type='OP_NODE_STATUS' AND NOT applied AND payload->>'node_id'=node::text
    AND payload ? 'display_name';
 RETURN QUERY SELECT 'unfinished_name_request',n=0,
  format('%s unfinished node-name requests; finish set_node_name with the original endpoint and name before removal',n);
 BEGIN
  storage:=partdist.addr_exec(p_host,p_port,'SELECT partdist.node_retirement_storage_status()::text')::jsonb;
  IF storage->>'node_id' IS DISTINCT FROM node::text OR jsonb_typeof(storage->'blockers') IS DISTINCT FROM 'array' THEN
   RAISE EXCEPTION 'target storage inventory returned a different node or malformed blockers';
  END IF;
 EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS why=MESSAGE_TEXT;storage:=NULL; END;
 RETURN QUERY SELECT 'target_local_replicas',coalesce(storage->>'idle'='true',false),
  coalesce(storage::text,'Cannot inspect target: '||coalesce(why,'no response')||'. Restore connectivity/identity before retrying.');
 RETURN QUERY SELECT 'target_physical_shard_tables',storage IS NOT NULL AND NOT EXISTS(
  SELECT 1 FROM jsonb_array_elements(storage->'blockers') b WHERE b->>'kind'='physical_shard_tables'),
  'Actual local shard relation inventory is included in target_local_replicas; unknown inventory blocks removal';
 RETURN QUERY SELECT 'target_parwal_directories',storage IS NOT NULL AND NOT EXISTS(
  SELECT 1 FROM jsonb_array_elements(storage->'blockers') b WHERE b->>'kind' IN ('unexplained_parwal','cleanup_receipt_conflict')),
  'ParWAL history is retained only with matching retired incarnation, absent storage and committed cleanup receipt; never delete directories to pass';
 RETURN QUERY SELECT 'target_data_hardstate',storage IS NOT NULL AND NOT EXISTS(
  SELECT 1 FROM jsonb_array_elements(storage->'blockers') b WHERE b->>'kind' IN ('unexplained_raft_history','cleanup_receipt_conflict','live_data_groups')),
  'Retained data RDL/hardstate requires the original cleanup receipt; live groups or unexplained history block removal';
 FOR peer IN SELECT node_id,hostname,port FROM partdist.node_map ORDER BY node_id LOOP
  observation:=NULL;why:=NULL;
  BEGIN
   observation:=partdist.addr_exec(peer.hostname,peer.port,
    format('SELECT partdist.node_removal_cluster_observation(%s)::text',node))::jsonb;
   peer_identity:=partdist.pg_raft_registered_node_identity(peer.node_id);
   expected:=jsonb_build_object('cluster_uuid',peer_identity->>'cluster_uuid','node_id',peer.node_id,
    'system_identifier',peer_identity->>'system_identifier','incarnation',peer_identity->>'incarnation');
   IF observation->'identity'->>'node_id' IS DISTINCT FROM peer.node_id::text
      OR peer_identity->>'hostname' IS DISTINCT FROM peer.hostname
      OR peer_identity->>'port' IS DISTINCT FROM peer.port::text
      OR NOT coalesce(observation->'identity' @> expected,false) THEN
    RAISE EXCEPTION 'peer identity differs from its registered endpoint';
   END IF;
   IF observation->'identity'->>'state'='retired' THEN
    IF peer.node_id<>node OR NOT EXISTS(
       SELECT FROM partdist.node_removal_intent i JOIN partdist.scale_operation_change c USING(operation_key)
       WHERE i.operation_key=key AND i.identity=expected AND i.hostname=p_host AND i.port=p_port
         AND c.group_id=0 AND c.change_action='member_remove'
         AND c.change_id::text=observation->'identity'->>'removal_request') THEN
     RAISE EXCEPTION 'sealed endpoint does not match the original removal identity and UUID';
    END IF;
   ELSIF observation->'identity'->>'state' IS DISTINCT FROM 'active'
         OR peer_identity->>'state' IS DISTINCT FROM 'active' THEN
    RAISE EXCEPTION 'surviving endpoint is not an active committed identity';
   END IF;
  EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS why=MESSAGE_TEXT;observation:=NULL; END;
  RETURN QUERY SELECT format('node_%s_raft_groups',peer.node_id),
   coalesce(observation->'membership_blockers'='[]'::jsonb AND observation->>'routes'='0' AND observation->>'placements'='0',false),
   coalesce(observation::text,format('Cannot inspect %s:%s: %s. Restore this peer and retry.',peer.hostname,peer.port,coalesce(why,'no response')));
  RETURN QUERY SELECT format('node_%s_transactions',peer.node_id),
   coalesce(observation->>'prepared'='0' AND observation->>'pending'='0' AND observation->>'coordinator_pending'='0',false),
   format('prepared=%s pending=%s coordinator registrations=%s; resolve through their VACU decisions before removal',
    coalesce(observation->>'prepared','unknown'),coalesce(observation->>'pending','unknown'),
    coalesce(observation->>'coordinator_pending','unknown'));
 END LOOP;
 -- This guarded workflow has exercised FINAL application, durable local
 -- sealing, committed RNI retirement, all-survivor reconciliation and offline
 -- completed retries together. Retain the underlying consensus capability
 -- and every drain/identity check; a capability is never removal authority.
 observation:=partdist.pg_raft_membership_status(0);
 RETURN QUERY SELECT 'control_group_removal_supported',
  coalesce(partdist.pg_raft_group_membership_change_supported(0)
   AND observation->>'source'='durable_config_journal'
   AND observation->>'configuration_snapshot_kind'='retained_prefix_checkpoint'
   AND (observation->>'leader_node')::integer>0,false),
  'Guarded worker removal requires the current control protocol, exact FINAL application, local retirement seal, committed identity retirement and reconciliation on every survivor. Preserve all history; loss of a prerequisite pauses the original request.';
END $fn$;
REVOKE ALL ON FUNCTION shardpg.remove_node_check(text,integer) FROM PUBLIC;

-- FINAL acknowledgement and target application are different milestones.
-- Wait for the exact original removal on the target; a timeout preserves the
-- request and never grants local retirement or metadata deletion authority.
CREATE OR REPLACE FUNCTION partdist.node_removal_wait_final(
 p_identity jsonb,p_host text,p_port integer,p_request uuid,p_final bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE observed jsonb; members jsonb; request jsonb; why text;
 deadline timestamptz:=clock_timestamp()+interval '120 seconds';
 node integer:=(p_identity->>'node_id')::integer;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='removal application wait requires the coordinator administrator';
 END IF;
 LOOP
  observed:=NULL;why:=NULL;
  BEGIN
   observed:=partdist.addr_exec(p_host,p_port,format(
    'SELECT jsonb_build_object(''identity'',partdist.pg_raft_node_identity_status(),''membership'',partdist.pg_raft_membership_status(0),''request'',partdist.pg_raft_control_membership_request_status(%L::uuid))::text',p_request))::jsonb;
  EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS why=MESSAGE_TEXT;
  END;
  IF observed IS NOT NULL THEN
   IF observed->'identity'->>'state' IS DISTINCT FROM 'active'
      OR NOT(observed->'identity' @> p_identity) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='removal target identity changed while waiting for FINAL',DETAIL=observed::text;
   END IF;
   members:=observed->'membership';request:=observed->'request';
   IF request->>'state'='final_committed' AND request->>'target_node'=node::text
      AND request->>'origin_event'='3' AND request->>'final_index'=p_final::text
      AND members->>'source'='durable_config_journal' AND members->>'phase'='stable'
      AND NOT(members->'committed_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'learners' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_old_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_new_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_learners' @> to_jsonb(ARRAY[node]))
      AND (members->>'last_applied')::bigint>=p_final
      AND members->'last_applied'=members->'journal_commit_index'
      AND members->'last_applied'=members->'last_log_index' THEN RETURN observed;
   END IF;
  END IF;
  IF clock_timestamp()>=deadline THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node removal is waiting for target FINAL application',
    DETAIL=jsonb_build_object('request_id',p_request,'required_final',p_final,'observed',observed,'cause',why)::text,
    HINT='Restore target control-log replication/application and repeat the same endpoint. Preserve the original UUID, Citus registration and all history.';
  END IF;
  PERFORM pg_sleep(1);
 END LOOP;
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_wait_final(jsonb,text,integer,uuid,bigint) FROM PUBLIC;

-- A committed retirement can precede a healthy survivor's application.
-- Keep the original identity/configuration predicates, and drive only control
-- replication while waiting. Neither a transport count nor elapsed time is
-- authority to remove an address or Citus registration.
CREATE OR REPLACE FUNCTION partdist.node_removal_wait_survivor(
 p_identity jsonb,p_peer integer,p_host text,p_port integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE expected jsonb; local_retired jsonb; observed jsonb; actual jsonb;
 registered jsonb; members jsonb; leader integer; why text;
 node integer:=(p_identity->>'node_id')::integer;
 deadline timestamptz:=clock_timestamp()+interval '120 seconds';
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='survivor retirement wait requires the coordinator administrator';
 END IF;
 expected:=partdist.pg_raft_registered_node_identity(p_peer);
 local_retired:=partdist.pg_raft_registered_node_identity(node);
 IF expected->>'state' IS DISTINCT FROM 'active'
    OR expected->>'hostname' IS DISTINCT FROM p_host OR expected->>'port' IS DISTINCT FROM p_port::text
    OR p_peer=node OR local_retired->>'state' IS DISTINCT FROM 'retired'
    OR NOT coalesce(local_retired @> p_identity,false) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='survivor wait requires the original retired identity and an active registered peer';
 END IF;
 LOOP
  observed:=NULL;why:=NULL;
  BEGIN
   observed:=partdist.addr_exec(p_host,p_port,format(
    'SELECT jsonb_build_object(''identity'',partdist.pg_raft_node_identity_status(),''retired'',partdist.pg_raft_registered_node_identity(%s),''membership'',partdist.pg_raft_membership_status(0))::text',node))::jsonb;
   actual:=observed->'identity';registered:=observed->'retired';members:=observed->'membership';
   IF actual->>'state' IS DISTINCT FROM 'active'
      OR actual->>'node_id' IS DISTINCT FROM p_peer::text
      OR actual->>'cluster_uuid' IS DISTINCT FROM expected->>'cluster_uuid'
      OR actual->>'system_identifier' IS DISTINCT FROM expected->>'system_identifier'
      OR actual->>'incarnation' IS DISTINCT FROM expected->>'incarnation' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='survivor endpoint identity does not match committed history';
   END IF;
   IF registered->>'state'='retired' AND coalesce(registered @> p_identity,false)
      AND members->>'source'='durable_config_journal' AND members->>'phase'='stable'
      AND NOT(members->'committed_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'learners' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_old_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_new_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_learners' @> to_jsonb(ARRAY[node]))
      AND (members->>'last_applied')::bigint>=(registered->>'last_index')::bigint
      AND (members->>'journal_commit_index')::bigint>=(registered->>'last_index')::bigint THEN
    RETURN observed;
   END IF;
  EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS why=MESSAGE_TEXT;
  END;
  IF clock_timestamp()>=deadline THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node %s has not applied the original control and identity retirement',p_peer),
    DETAIL=jsonb_build_object('peer',p_peer,'endpoint',format('%s:%s',p_host,p_port),'observed',observed,'cause',why)::text,
    HINT='Restore the diagnosed identity, connection or control application prerequisite and repeat the same removal endpoint. Keep the original request and all history.';
  END IF;
  -- This fixed native endpoint proves a fresh leader majority and ships only
  -- group zero. It cannot restore/replay business data or finish VACU branches.
  leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
  IF coalesce(leader,0)>0 THEN
   BEGIN
    PERFORM partdist.node_exec(leader,format('SELECT partdist.pg_raft_control_catchup(%s)::text',p_peer));
   EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS why=MESSAGE_TEXT;
   END;
  END IF;
  PERFORM pg_sleep(0.25);
 END LOOP;
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_wait_survivor(jsonb,integer,text,integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION shardpg.remove_node(p_host text,p_port integer)
RETURNS text LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE node integer; key text; coord record; peer record; registered jsonb; identity jsonb;
 intent jsonb; receipt jsonb; observation jsonb; members jsonb; answer jsonb; peers jsonb;
 change uuid; leader integer; raw text; phase text:='preflight';
 cause text; why text; remote_detail text; hint text; retirement_deadline timestamptz; retirement_reply text;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 BEGIN
 IF NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node removal must connect to the coordinator';
 END IF;
 IF p_host IS NULL OR p_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
    OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='node removal requires a valid DNS/IPv4 host and port 1..65535';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,1);
 SELECT hostname,port INTO STRICT coord FROM partdist.node_map
  WHERE node_id=current_setting('pg_raft.coordinator_node_id')::integer AND status='active';
 SELECT node_id INTO node FROM partdist.node_map WHERE hostname=p_host AND port=p_port;
 IF NOT FOUND THEN
  -- After the address projection is removed, only an exact old intent can
  -- identify this retry. Never interpret an absent endpoint as successful.
  SELECT to_jsonb(i) INTO intent FROM partdist.node_removal_intent i
   WHERE hostname=p_host AND port=p_port ORDER BY created_at DESC LIMIT 1;
  node:=(intent->'identity'->>'node_id')::integer;
 END IF;
 IF node IS NULL OR node=current_setting('pg_raft.coordinator_node_id')::integer THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='removal target is unknown or is the coordinator',
   HINT='Use the original worker endpoint. An absent node without a durable removal intent is not an idempotent success.';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity(node);
 IF registered->>'state' IS NULL OR registered->>'state' NOT IN ('active','retired')
    OR registered->>'hostname' IS DISTINCT FROM p_host OR registered->>'port' IS DISTINCT FROM p_port::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='removal target has no matching committed identity and address';
 END IF;
 identity:=jsonb_build_object('cluster_uuid',registered->>'cluster_uuid','node_id',node,
  'system_identifier',registered->>'system_identifier','incarnation',registered->>'incarnation');
 IF intent IS NOT NULL AND intent->'identity' IS DISTINCT FROM identity THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='endpoint was reused for a different node incarnation; original removal cannot continue';
 END IF;
 key:=format('remove:%s:%s:%s',identity->>'cluster_uuid',node,identity->>'incarnation');
 answer:=partdist.node_removal_completed(key);
 IF answer IS NOT NULL THEN RETURN answer::text; END IF;
 IF EXISTS(SELECT 1 FROM partdist.control_proposal_intent
   WHERE operation_type='OP_NODE_STATUS' AND NOT applied AND payload->>'node_id'=node::text
     AND payload ? 'display_name') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node removal is waiting for the original display-name request',
   HINT='Finish set_node_name with the original endpoint and name, then retry this removal. Retain the name intent and control history.';
 END IF;
 receipt:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_node_retirement_status()::text')::jsonb;
 IF NOT(receipt @> identity) OR receipt->>'state' IS NULL OR receipt->>'state' NOT IN ('not_retired','retired') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='target service identity or retirement history differs from the original endpoint';
 END IF;
 IF EXISTS(SELECT 1 FROM partdist.scale_operation WHERE (source_node=node OR target_node=node)
    AND operation_key<>key AND confirmed_stage<>'complete') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node has unfinished expansion or replica migration requests',
   HINT='Resume each original request through source cleanup before retrying node removal.';
 END IF;
 observation:=partdist.addr_exec(p_host,p_port,'SELECT partdist.node_retirement_storage_status()::text')::jsonb;
 IF observation->>'idle' IS DISTINCT FROM 'true' OR observation->>'node_id' IS DISTINCT FROM node::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node still has live replicas, pending transactions or unexplained storage',
   DETAIL=observation::text,
   HINT='Finish original replica cleanup requests. Keep their receipts, retired ParWAL and Raft history; do not manually erase directories.';
 END IF;
 SELECT jsonb_agg(jsonb_build_object('node_id',node_id,'hostname',hostname,'port',port) ORDER BY node_id)
  INTO peers FROM partdist.node_map WHERE node_id<>node AND status='active';
 IF peers IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='removal has no surviving registered nodes'; END IF;
 FOR peer IN SELECT * FROM jsonb_to_recordset(peers) x(node_id integer,hostname text,port integer) LOOP
  observation:=partdist.addr_exec(peer.hostname,peer.port,format('SELECT partdist.node_removal_cluster_observation(%s)::text',node))::jsonb;
  IF observation->'identity'->>'node_id' IS DISTINCT FROM peer.node_id::text
     OR observation->'identity'->>'state' IS DISTINCT FROM 'active'
     OR observation->'identity'->>'cluster_uuid' IS DISTINCT FROM identity->>'cluster_uuid'
     OR observation->'membership_blockers' IS DISTINCT FROM '[]'::jsonb
     OR observation->>'routes' IS DISTINCT FROM '0' OR observation->>'placements' IS DISTINCT FROM '0'
     OR observation->>'prepared' IS DISTINCT FROM '0' OR observation->>'pending' IS DISTINCT FROM '0'
     OR observation->>'coordinator_pending' IS DISTINCT FROM '0' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node removal drain check failed on node %s',peer.node_id),
    DETAIL=left(observation::text,4000),HINT='Restore the reported node or finish the original group transitions and transactions, then retry the same endpoint.';
  END IF;
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(key,'remove_node',NULL,node,'{}','intent','confirmed',identity);
 intent:=partdist.addr_exec(coord.hostname,coord.port,
  format('SELECT partdist.node_removal_reserve(%L,%L::jsonb,%L,%s)::text',key,identity,p_host,p_port))::jsonb;
 change:=partdist.scale_operation_change_id_remote(key,0,'member_remove');
 IF receipt->>'state'='retired' AND receipt->>'removal_request' IS DISTINCT FROM change::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node seal belongs to a different original removal UUID';
 END IF;
 PERFORM partdist.scale_operation_note_remote(key,'remove_node',NULL,node,'{}','drained','confirmed',jsonb_build_object('request_id',change));
 phase:='control_remove';
 PERFORM partdist.node_removal_member_request(key,false);
 answer:=partdist.node_removal_member_request(key,true);
 IF receipt->>'state'<>'retired' THEN
  phase:='final_application';
  PERFORM partdist.node_removal_wait_final(identity,p_host,p_port,change,(answer->>'final_index')::bigint);
 END IF;
 phase:='local_retirement';
 receipt:=partdist.addr_exec(p_host,p_port,format('SELECT partdist.pg_raft_control_retire_removed(%L::uuid)::text',change))::jsonb;
 IF receipt->>'state' IS DISTINCT FROM 'retired' OR NOT(receipt @> identity)
    OR receipt->>'removal_request' IS DISTINCT FROM change::text
    OR receipt->>'final_index' IS DISTINCT FROM answer->>'final_index' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node local retirement result is unknown; retain the original request and history';
 END IF;
 phase:='identity_retirement';
 leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
 BEGIN
  raw:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_retire_node_identity(%s,%L,%L::uuid,%L::uuid)::text',
   node,identity->>'system_identifier',identity->>'incarnation',change));
  retirement_reply:=raw;
 EXCEPTION WHEN OTHERS THEN retirement_reply:=SQLSTATE||': '||SQLERRM;
 END;
 retirement_deadline:=clock_timestamp()+interval '120 seconds';
 LOOP
  -- The original RPC may have appended a valid record before losing its
  -- confirmation. Independently observe current committed RNI, retaining
  -- the same immutable identity and removal UUID; do not append a new intent.
  registered:=partdist.pg_raft_registered_node_identity(node);
  EXIT WHEN registered->>'state'='retired' AND registered @> identity
    AND registered->>'hostname'=p_host AND registered->>'port'=p_port::text;
  IF clock_timestamp()>=retirement_deadline THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node identity retirement is pending or unknown; retry the same removal UUID',
    DETAIL=jsonb_build_object('original_reply',retirement_reply,'registered',registered,'request_id',change)::text;
  END IF;
  PERFORM pg_sleep(1);
 END LOOP;
 -- Every survivor must apply the original revocation before metadata
 -- removal. A healthy asynchronous applier may lag the committed RNI read.
 phase:='survivor_application';
 FOR peer IN SELECT * FROM jsonb_to_recordset(peers) x(node_id integer,hostname text,port integer) LOOP
  PERFORM partdist.node_removal_wait_survivor(identity,peer.node_id,peer.hostname,peer.port);
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(key,'remove_node',NULL,node,'{}','membership_committed','confirmed',
  jsonb_build_object('request_id',change,'local_seal',receipt));
 phase:='citus_removal';
 PERFORM partdist.scale_operation_note_remote(key,'remove_node',NULL,node,'{}','citus_removed','unknown',jsonb_build_object('request_id',change));
 raw:=partdist.addr_exec(coord.hostname,coord.port,format('SELECT partdist.node_metadata_command(%L,%L,%s,%L,%L,%L)',
  'remove',p_host,p_port,identity,current_user,current_database()));
 IF raw IS DISTINCT FROM 'completed' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='Citus removal result is unknown; repeat the original node request'; END IF;
 phase:='address_projection';
 FOR peer IN SELECT * FROM jsonb_to_recordset(peers) x(node_id integer,hostname text,port integer) LOOP
  raw:=partdist.addr_exec(peer.hostname,peer.port,format('SELECT partdist.reconcile_retired_node_address(%L::jsonb,%L,%s)::text',identity,p_host,p_port));
  IF raw IS DISTINCT FROM 'true' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('retired address reconciliation remains pending on node %s',peer.node_id);
  END IF;
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(key,'remove_node',NULL,node,'{}','citus_removed','confirmed',jsonb_build_object('request_id',change));
 PERFORM partdist.scale_operation_note_remote(key,'remove_node',NULL,node,'{}','complete','confirmed',jsonb_build_object('request_id',change,'history_retained',true));
 RETURN jsonb_build_object('state','complete','operation_key',key,'node_id',node,'request_id',change,
  'history_retained',true,'retired_endpoint_sealed',true,'surviving_nodes',peers)::text;
 EXCEPTION WHEN query_canceled OR OTHERS THEN
  GET STACKED DIAGNOSTICS cause=RETURNED_SQLSTATE,why=MESSAGE_TEXT,remote_detail=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
  RAISE EXCEPTION USING ERRCODE=cause,MESSAGE=format('node removal stopped at %s: %s',phase,why),
   DETAIL=jsonb_build_object('operation_key',key,'request_id',change,'endpoint',format('%s:%s',p_host,p_port),
    'phase',phase,'cause',left(remote_detail,2000),'remote_outcome_may_be_committed',phase<>'preflight')::text,
   HINT=coalesce(nullif(hint,''),'Preserve the node, original operation and all history. Restore the reported prerequisite and retry the identical endpoint; do not remove Citus entries or files manually.');
 END;
END $fn$;
REVOKE ALL ON FUNCTION shardpg.remove_node(text,integer) FROM PUBLIC;
