CREATE OR REPLACE FUNCTION shardpg.add_node(p_host text,p_port integer)
RETURNS TABLE(step text,detail text,secs integer) LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE started timestamptz:=clock_timestamp(); deadline timestamptz; coord record; local_obs jsonb; target jsonb;
 ident jsonb; registered jsonb; intent jsonb; members jsonb; remote_members jsonb; peer jsonb; peer_obs jsonb;
 node integer; voter integer; key text; idx bigint; learner uuid; promote uuid; metadata record;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='add_node must connect to the Citus coordinator as superuser',
   HINT='Run shardpgctl on a management machine with --coordinator-host/--coordinator-port. Logging into the coordinator machine is not required.';
 END IF;
 IF p_host IS NULL OR p_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$' OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='invalid target endpoint',HINT='Use a DNS/IPv4 host of 1..127 ASCII characters and port 1..65535. IPv6 peer syntax is not supported.';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,1);
 SELECT hostname,port INTO STRICT coord FROM partdist.node_map WHERE node_id=current_setting('pg_raft.coordinator_node_id')::integer AND status='active';
 local_obs:=partdist.node_admission_observation();
 PERFORM partdist.node_admission_check_observation(local_obs,local_obs,'coordinator');
 target:=partdist.addr_exec(p_host,p_port,'SELECT partdist.node_admission_observation()::text')::jsonb;
 PERFORM partdist.node_admission_check_observation(local_obs,target,format('%s:%s',p_host,p_port));
 node:=(target->'identity'->>'node_id')::integer;
 ident:=jsonb_build_object('cluster_uuid',target->'identity'->>'cluster_uuid','node_id',node,
  'system_identifier',target->'identity'->>'system_identifier','incarnation',target->'identity'->>'incarnation');
 IF node NOT BETWEEN 1 AND 65534 OR node=current_setting('pg_raft.coordinator_node_id')::integer
    OR target->'identity'->>'incarnation'=local_obs->'identity'->>'incarnation'
    OR target->'identity'->>'system_identifier'=local_obs->'identity'->>'system_identifier' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='target node number or persistent identity conflicts with coordinator';
 END IF;
 IF EXISTS(SELECT 1 FROM partdist.node_map m WHERE (m.node_id=node AND (m.hostname<>p_host OR m.port<>p_port))
    OR (m.node_id<>node AND m.hostname=p_host AND m.port=p_port)) THEN
  RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='target address conflicts with the existing node map',HINT='Retain the existing identity and use its original endpoint; do not overwrite registration rows.';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity(node);
 IF registered IS NOT NULL AND (registered->>'state'='retired'
    OR (registered - ARRAY['state','hostname','port','last_index','last_term','ledger_commit_index']) IS DISTINCT FROM ident
    OR (coalesce(registered->>'hostname','')<>'' AND (registered->>'hostname'<>p_host OR (registered->>'port')::integer<>p_port))) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='target conflicts with committed identity/address history or requires controlled rejoin';
 END IF;
 IF target->'shards'<>'[]'::jsonb AND NOT EXISTS(SELECT 1 FROM pg_dist_node WHERE nodename=p_host AND nodeport=p_port AND isactive AND noderole='primary') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='unregistered target already has Citus shard metadata',HINT='Do not import an unrelated database. Inspect its cluster provenance and finish the original registration request.';
 END IF;
 members:=partdist.pg_raft_membership_status(0);
 FOR voter IN SELECT value::integer FROM jsonb_array_elements_text(members->'committed_voters') LOOP
  peer:=partdist.pg_raft_registered_node_identity(voter);
  IF peer->>'state' IS DISTINCT FROM 'active' OR coalesce(peer->>'hostname','')='' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('control voter %s lacks a verified active address',voter);
  END IF;
  peer_obs:=partdist.addr_exec(peer->>'hostname',(peer->>'port')::integer,'SELECT partdist.node_admission_observation()::text')::jsonb;
  PERFORM partdist.node_admission_check_observation(local_obs,peer_obs,format('control voter %s',voter));
  IF peer_obs->'identity'->>'node_id' IS DISTINCT FROM voter::text
     OR peer_obs->'identity'->>'incarnation' IS DISTINCT FROM peer->>'incarnation'
     OR peer_obs->'identity'->>'system_identifier' IS DISTINCT FROM peer->>'system_identifier' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('control voter %s endpoint identity mismatch',voter);
  END IF;
 END LOOP;
 key:=format('add:%s:%s:%s',ident->>'cluster_uuid',node,ident->>'incarnation');
 PERFORM partdist.scale_operation_note_remote(key,'add_node',NULL,node,'{}','intent','confirmed',jsonb_build_object('identity',ident,'host',p_host,'port',p_port));
 intent:=partdist.addr_exec(coord.hostname,coord.port,format('SELECT partdist.node_admission_reserve(%L,%L::jsonb,%L,%s)::text',key,ident::text,p_host,p_port))::jsonb;
 IF intent IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission reservation outcome unknown',HINT='Retry the identical endpoint; no request may be sent without its persisted UUID.'; END IF;
 IF registered IS NULL THEN
  idx:=partdist.node_admission_request(key,'stage',ident,p_host,p_port,(intent->>'stage_id')::uuid);
 END IF;
 IF registered IS NULL OR coalesce(registered->>'hostname','')='' THEN
  idx:=partdist.node_admission_request(key,'address',ident,p_host,p_port,(intent->>'address_id')::uuid);
 END IF;
 -- Allow the passive prefix to install the staged identity before activation.
 deadline:=clock_timestamp()+interval '120 seconds';
 LOOP
  target:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_node_identity_status()::text')::jsonb;
  -- RNI can be learned from the authenticated passive-prefix proof before
  -- this node has durably appended/applied the same control prefix. Identity
  -- discovery alone is not activation readiness. Observe real progress here;
  -- the C activation path still verifies the exact current boundary itself.
  members:=partdist.pg_raft_membership_status(0);
  remote_members:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_membership_status(0)::text')::jsonb;
  EXIT WHEN target->>'state' IN ('staging','active')
    AND remote_members->>'phase'='stable'
    AND remote_members->'config_index'=members->'config_index'
    AND remote_members->'config_term'=members->'config_term'
    AND remote_members->'committed_voters'=members->'committed_voters'
    AND remote_members->'learners'=members->'learners'
    AND (remote_members->>'last_applied')::bigint>=(members->>'journal_commit_index')::bigint
    AND (remote_members->>'journal_commit_index')::bigint>=(members->>'journal_commit_index')::bigint;
  IF clock_timestamp()>deadline THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission paused at passive control-prefix catch-up',
    DETAIL=format('operation=%s identity=%s target_commit=%s target_applied=%s required_commit=%s target_config=%s required_config=%s',
     key,target->>'state',remote_members->>'journal_commit_index',remote_members->>'last_applied',
     members->>'journal_commit_index',remote_members->>'config_index',members->>'config_index'),
    HINT='Preserve the original node and request IDs. Check target apply/storage and control replication logs, then repeat add-node with the same endpoint; identity discovery has not granted a vote.';
  END IF;
  PERFORM pg_sleep(1);
 END LOOP;
 IF registered IS NULL OR registered->>'state'<>'active' THEN
  idx:=partdist.node_admission_request(key,'activate',ident,p_host,p_port,(intent->>'activate_id')::uuid);
 END IF;
 PERFORM partdist.scale_operation_note_remote(key,'add_node',NULL,node,'{}','address_registered','confirmed',jsonb_build_object('identity',ident));
 learner:=partdist.scale_operation_change_id_remote(key,0,'learner_add');
 promote:=partdist.scale_operation_change_id_remote(key,0,'learner_promote');
 members:=partdist.pg_raft_membership_status(0);
 IF NOT(members->'committed_voters' @> to_jsonb(ARRAY[node])) THEN
  -- Exact retries use the original UUID even after a leader change or a
  -- durable uncommitted configuration. The C protocol resolves conflicts.
  idx:=partdist.node_admission_request(key,'learner',ident,p_host,p_port,learner);
  deadline:=clock_timestamp()+interval '120 seconds';
  LOOP
   members:=partdist.pg_raft_membership_status(0);
   remote_members:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_membership_status(0)::text')::jsonb;
   EXIT WHEN remote_members->'config_index'=members->'config_index'
      AND (remote_members->>'last_applied')::bigint>=(members->>'journal_commit_index')::bigint
      AND (remote_members->>'journal_commit_index')::bigint>=(members->>'journal_commit_index')::bigint;
   IF clock_timestamp()>deadline THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission paused at learner catch-up',DETAIL='operation='||key,HINT='Restore target storage/connectivity and repeat the same endpoint; learner receives no vote.'; END IF;
   PERFORM pg_sleep(1);
  END LOOP;
  PERFORM partdist.scale_operation_note_remote(key,'add_node',NULL,node,'{}','learner_ready','confirmed',jsonb_build_object('config_index',members->'config_index','request_id',learner));
  idx:=partdist.node_admission_request(key,'promote',ident,p_host,p_port,promote);
  idx:=partdist.node_admission_request(key,'finalize',ident,p_host,p_port,promote);
 END IF;
 -- FINAL may be committed on the leader before the target has applied it.
 -- Wait until both sides have applied the same committed FINAL configuration;
 -- sync_node_metadata performs its own independent checks immediately after.
 deadline:=clock_timestamp()+interval '120 seconds';
 LOOP
  members:=partdist.pg_raft_membership_status(0);
  remote_members:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_membership_status(0)::text')::jsonb;
  target:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_node_identity_status()::text')::jsonb;
  IF target->>'cluster_uuid' IS DISTINCT FROM ident->>'cluster_uuid'
     OR target->>'incarnation' IS DISTINCT FROM ident->>'incarnation'
     OR target->>'system_identifier' IS DISTINCT FROM ident->>'system_identifier'
     OR target->>'node_id' IS DISTINCT FROM node::text THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission target identity changed during stable membership catch-up',
    DETAIL='operation='||key,
    HINT='Preserve the original node and request IDs. Check the target endpoint and durable node identity; do not create a replacement identity.';
  END IF;
  EXIT WHEN target->>'state'='active'
   AND members->>'phase'='stable' AND remote_members->>'phase'='stable'
   AND remote_members->'local_voter'='true'::jsonb
   AND members->'committed_voters' @> to_jsonb(ARRAY[node])
   AND remote_members->'config_index'=members->'config_index'
   AND remote_members->'config_term'=members->'config_term'
   AND remote_members->'committed_voters'=members->'committed_voters'
   AND remote_members->'learners'=members->'learners'
   AND (remote_members->>'last_applied')::bigint>=(members->>'config_index')::bigint
   AND (remote_members->>'journal_commit_index')::bigint>=(members->>'config_index')::bigint;
  IF clock_timestamp()>deadline THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission paused at stable membership catch-up',
    DETAIL=format('operation=%s target_commit=%s target_applied=%s target_config=%s required_config=%s',
     key,remote_members->>'journal_commit_index',remote_members->>'last_applied',
     remote_members->>'config_index',members->>'config_index'),
    HINT='Preserve the original node and request IDs. Check target apply and connectivity, then repeat add-node with the same endpoint.';
  END IF;
  PERFORM pg_sleep(1);
 END LOOP;
 -- Only the fixed pure metadata RPCs use Citus native commit.
 FOR metadata IN SELECT * FROM shardpg.sync_node_metadata(p_host,p_port) LOOP
  step:=metadata.step;detail:=metadata.detail::text;secs:=extract(epoch FROM clock_timestamp()-started)::integer;RETURN NEXT;
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(key,'add_node',NULL,node,'{}','complete','confirmed',jsonb_build_object('identity',ident,'metadata_verified',true));
 step:='complete';detail:=jsonb_build_object('operation_key',key,'node_id',node,'host',p_host,'port',p_port,'state','joined','shards_moved',false)::text;
 secs:=extract(epoch FROM clock_timestamp()-started)::integer;RETURN NEXT;
END $fn$;