-- Resumable product preparation for one colocated replica move. The operation
-- journal is an observation, never consensus or permission to delete storage.
CREATE TABLE IF NOT EXISTS partdist.replica_move_intent (
 operation_key text NOT NULL REFERENCES partdist.scale_operation(operation_key),
 group_id bigint NOT NULL CHECK(group_id>0),
 source_leader integer NOT NULL,
 source_identity jsonb NOT NULL,
 target_identity jsonb NOT NULL,
 invitation uuid NOT NULL UNIQUE,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(operation_key,group_id)
);
REVOKE ALL ON partdist.replica_move_intent FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_move_reserve(
 p_key text,p_group bigint,p_leader integer,p_source jsonb,p_target jsonb,p_invitation uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; old partdist.replica_move_intent%ROWTYPE;
 member jsonb; history jsonb; target_state jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica move intent requires the coordinator superuser';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key FOR UPDATE;
 IF op.operation_kind<>'move_replica' OR p_group<>ALL(op.shard_ids)
    OR p_leader IS NULL OR p_leader NOT BETWEEN 1 AND 65534 OR p_leader=op.target_node
    OR p_source->>'node_id' IS DISTINCT FROM p_leader::text
    OR p_target->>'node_id' IS DISTINCT FROM op.target_node::text
    OR p_source->>'state' IS DISTINCT FROM 'active' OR p_target->>'state' IS DISTINCT FROM 'active'
    OR (p_source-'ledger_commit_index') IS DISTINCT FROM
       (partdist.pg_raft_registered_node_identity(p_leader)-'ledger_commit_index')
    OR (p_target-'ledger_commit_index') IS DISTINCT FROM
       (partdist.pg_raft_registered_node_identity(op.target_node)-'ledger_commit_index')
    OR NOT EXISTS(SELECT 1 FROM partdist.scale_operation_change WHERE operation_key=p_key
         AND group_id=p_group AND change_action='learner_add' AND change_id=p_invitation) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica move intent identity or invitation does not match durable registration';
 END IF;
 IF current_setting('fsync')<>'on' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica move journal requires fsync'; END IF;
 PERFORM set_config('synchronous_commit','on',true);
 INSERT INTO partdist.replica_move_intent(operation_key,group_id,source_leader,source_identity,target_identity,invitation)
 VALUES(p_key,p_group,p_leader,p_source,p_target,p_invitation) ON CONFLICT DO NOTHING;
 SELECT * INTO STRICT old FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=p_group;
 -- The tentative sender can change only before the first invitation has
 -- entered the authoritative history. Never reinterpret an imported prefix.
 IF old.source_leader<>p_leader AND old.invitation=p_invitation
    AND op.confirmed_stage='intent'
    AND (old.target_identity-'ledger_commit_index')=(p_target-'ledger_commit_index')
    AND NOT EXISTS(SELECT FROM partdist.scale_operation_event e WHERE e.operation_key=p_key
         AND e.evidence->>'group_id'=p_group::text AND e.evidence ? 'action'
         AND e.evidence->>'action'<>'invite') THEN
  member:=partdist.node_exec(p_leader,format('SELECT partdist.pg_raft_membership_status(%s)::text',p_group))::jsonb;
  IF member->>'role'='leader' AND member->>'phase'='stable'
     AND (member->>'local_node')::integer=p_leader AND NOT(member->'learners' @> to_jsonb(ARRAY[op.target_node]))
     AND partdist.node_exec(p_leader,format('SELECT partdist.pg_raft_group_read_barrier(%s,%s)::text',
         p_group,(member->>'current_term')::bigint))::bigint>0 THEN
   history:=partdist.node_exec(p_leader,format(
     'SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',p_group,p_invitation))::jsonb;
   target_state:=partdist.node_exec(op.target_node,format(
     'SELECT partdist.pg_raft_local_incarnation_status(%s)::text',p_group))::jsonb;
   IF history->>'state'='not_observed_locally' AND (history->>'origin_index')::bigint=0
      AND (history->>'generation')::bigint=(member->>'generation')::bigint
      AND history->>'local_commit_index'=history->>'local_last_index'
      AND target_state->>'status'='never_seen'
      AND (target_state->>'node_id')::integer=op.target_node
      AND target_state->>'cluster_uuid'=p_target->>'cluster_uuid'
      AND target_state->>'system_identifier'=p_target->>'system_identifier' THEN
    INSERT INTO partdist.scale_operation_event(operation_key,attempted_stage,outcome,evidence)
      VALUES(p_key,'intent','confirmed',jsonb_build_object('group_id',p_group,'previous_sender',old.source_identity,
       'current_sender',p_source,'invitation',p_invitation,'verified_history',history));
    UPDATE partdist.replica_move_intent SET source_leader=p_leader,source_identity=p_source
     WHERE operation_key=p_key AND group_id=p_group RETURNING * INTO STRICT old;
   END IF;
  END IF;
 END IF;
 -- The registry's observation cursor can advance without changing identity.
 IF old.source_leader<>p_leader OR old.invitation<>p_invitation
    OR (old.source_identity-ARRAY['ledger_commit_index']) IS DISTINCT FROM (p_source-ARRAY['ledger_commit_index'])
    OR (old.target_identity-ARRAY['ledger_commit_index']) IS DISTINCT FROM (p_target-ARRAY['ledger_commit_index']) THEN
  RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='replica move retry changed the original source or target incarnation',
   HINT='Preserve the original replicas and invitation. A new leader is not permission to overwrite an existing baseline origin.';
 END IF;
 RETURN to_jsonb(old);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_reserve(text,bigint,integer,jsonb,jsonb,uuid) FROM PUBLIC;

-- Only fixed requests, each on an independent normal VACU-enabled connection.
-- Reply loss remains UNKNOWN; the immutable invitation makes a retry safe.
CREATE OR REPLACE FUNCTION partdist.replica_move_prepare_request(
 p_key text,p_group bigint,p_action text)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; intent partdist.replica_move_intent%ROWTYPE;
 node integer; command text; raw text; phase text; answer jsonb;
 code text; why text; detail text; hint text;
 lag text[];
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica move requests require the coordinator superuser';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 SELECT * INTO STRICT intent FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=p_group;
 IF op.operation_kind<>'move_replica' OR p_group<>ALL(op.shard_ids) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica move request is outside its recorded shard set';
 END IF;
 CASE p_action
 WHEN 'invite' THEN
  node:=intent.source_leader;phase:='target_prepared';
  command:=format('SELECT to_jsonb(partdist.pg_raft_group_add_learner(%s,%s,%L::uuid))::text',p_group,op.target_node,intent.invitation);
 WHEN 'storage' THEN
  node:=op.target_node;phase:='target_prepared';
  command:=format('SELECT partdist.prepare_learner_storage(%s,%s,%L::uuid)::text',p_group,intent.source_leader,intent.invitation);
 WHEN 'baseline' THEN
  node:=intent.source_leader;phase:='baseline_replayed';
  command:=format('SELECT partdist.pg_raft_group_prepare_learner_baseline(%s,%s,%L::uuid)::text',p_group,op.target_node,intent.invitation);
 WHEN 'restore' THEN
  node:=op.target_node;phase:='baseline_replayed';
  command:=format('SELECT partdist.restore_learner_baseline(%s,%s,%L::uuid,120000)::text',p_group,intent.source_leader,intent.invitation);
 WHEN 'admit' THEN
  node:=op.target_node;phase:='baseline_replayed';
  command:=format('SELECT partdist.pg_raft_group_admit_learner(%s,%s,%L::uuid)::text',p_group,intent.source_leader,intent.invitation);
 WHEN 'verify' THEN
  -- The immutable source is the provenance of the imported baseline, not
  -- a permanent leader assignment. Admission already sealed that origin;
  -- obtain a fresh proof from the current leader without importing again.
  node:=partdist.group_leader_now(p_group,ARRAY[op.source_node,op.target_node,intent.source_leader]);
  IF node IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica verification is waiting for a current group leader',
    HINT='Retain the original invitation and both replicas, restore quorum, and retry the same endpoints.';
  END IF;
  answer:=partdist.node_exec(op.target_node,format(
   'SELECT partdist.pg_raft_group_learner_admission_status(%s,%s,%L::uuid)::text',
   p_group,intent.source_leader,intent.invitation))::jsonb;
  IF answer->>'state' IS DISTINCT FROM 'admission_recorded' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica verification requires the original durable admission receipt';
  END IF;
  answer:=NULL;phase:='baseline_replayed';
  command:=format('SELECT partdist.pg_raft_group_verify_learner(%s,%s)::text',p_group,op.target_node);
 ELSE RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='unknown replica preparation action';
 END CASE;
 PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
  phase,'unknown',jsonb_build_object('group_id',p_group,'action',p_action,'invitation',intent.invitation));
 BEGIN
  raw:=partdist.node_exec(node,command);answer:=raw::jsonb;
 EXCEPTION WHEN OTHERS THEN
  GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE,why=MESSAGE_TEXT,detail=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
 END;
 -- The target observed this progress while holding the group transition.
 -- Sample it from that precise verification, not two later network requests.
 -- An unrecognized peer diagnostic retains the normal unknown-outcome path.
 IF p_action='verify' AND answer IS NULL THEN
  lag:=regexp_match(why,
   'Target replica readiness failed [(]55000[)]: pg_raft: replica has not applied the exact leader term/configuration/prefix[.] Detail: '
   'group=([0-9]+) local_node=([0-9]+) expected_leader=([0-9]+) expected_term=([0-9]+) expected_commit=([0-9]+) '
   'local_last=([0-9]+) local_commit=([0-9]+) local_applied=([0-9]+) expected_config=([0-9]+/[0-9]+) '
   'local_config=([0-9]+/[0-9]+) follower_matches=true learner=true voting_required=false[.]');
  IF lag[1]=p_group::text AND lag[2]=op.target_node::text AND lag[3]=node::text
     AND lag[5]=lag[6] AND lag[5]=lag[7] AND lag[9]=lag[10]
     AND lag[8]::numeric<lag[5]::numeric THEN
   RETURN jsonb_build_object('state','learner_apply_pending','group_id',p_group,'target',op.target_node,
       'invitation',intent.invitation,'leader',node,'term',lag[4]::numeric,
       'commit_index',lag[5]::numeric,'last_applied',lag[8]::numeric);
  END IF;
 END IF;
 IF answer IS NULL OR answer='null'::jsonb OR (p_action='invite' AND
    (jsonb_typeof(answer)<>'number' OR answer::text !~ '^[1-9][0-9]*$')) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica preparation %s is pending or its outcome is unknown',p_action),
   DETAIL=jsonb_build_object('operation',p_key,'group_id',p_group,'node',node,'invitation',intent.invitation,
       'SQLSTATE',code,'message',left(why,800),'detail',left(detail,1000),'hint',left(hint,800))::text,
   HINT='Retain source and target. Restore connectivity or the diagnosed prerequisite, then repeat the same move endpoints. Do not initialize a new copy or delete data after a timeout.';
 END IF;
 RETURN answer;
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_prepare_request(text,bigint,text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION shardpg.prepare_replica_move(
 p_shard text,p_from_host text,p_from_port integer,p_to_host text,p_to_port integer)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE bucket record; coord record; src integer; dst integer; n bigint; g bigint; leader integer; origin integer;
 key text; intent jsonb; invitation uuid; members jsonb; source_ident jsonb; target_ident jsonb;
 current_ident jsonb; storage jsonb; answer jsonb; all_ready boolean:=true;
 pre jsonb; post jsonb; boot text; local_obs jsonb; target_obs jsonb; completed_key text;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica preparation must connect to the coordinator as superuser',
   HINT='The client may run on a management machine; use the coordinator database endpoint.';
 END IF;
 IF p_from_host IS NULL OR p_to_host IS NULL
    OR p_from_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
    OR p_to_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
    OR p_from_port IS NULL OR p_to_port IS NULL
    OR p_from_port NOT BETWEEN 1 AND 65535 OR p_to_port NOT BETWEEN 1 AND 65535 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='invalid replica move endpoints';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,1);
 SELECT * INTO bucket FROM partdist.colocated_bucket(p_shard);
 IF bucket.sids IS NULL OR cardinality(bucket.sids)=0 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='replica move shard has no colocated bucket';
 END IF;
 PERFORM pg_advisory_xact_lock(bucket.colocationid,bucket.minv);
 -- A fully completed request remains observable after the source worker's
 -- address projection is removed. Exact stored incarnations/endpoints and
 -- the original bucket are required; an unknown absent node is not success.
 SELECT o.operation_key INTO completed_key FROM partdist.scale_operation o
  JOIN partdist.replica_move_completion c ON c.operation_key=o.operation_key
  WHERE o.operation_kind='move_replica' AND o.confirmed_stage='complete' AND o.shard_ids=bucket.sids
    AND c.source_identity->>'hostname'=p_from_host AND c.source_identity->>'port'=p_from_port::text
    AND c.target_identity->>'hostname'=p_to_host AND c.target_identity->>'port'=p_to_port::text
    AND (partdist.pg_raft_registered_node_identity(o.source_node)-ARRAY['state','last_index','last_term','ledger_commit_index'])
       = (c.source_identity-ARRAY['state','last_index','last_term'])
    AND (partdist.pg_raft_registered_node_identity(o.target_node)-ARRAY['state','last_index','last_term','ledger_commit_index'])
       = (c.target_identity-ARRAY['state','last_index','last_term'])
  ORDER BY o.created_at DESC LIMIT 1;
 IF completed_key IS NOT NULL THEN
  answer:=partdist.replica_move_completed(completed_key);
  IF answer IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed migration observation changed; retry the same endpoints'; END IF;
  step:='complete';detail:=answer;RETURN NEXT;RETURN;
 END IF;
 SELECT count(*),min(node_id) INTO n,src FROM partdist.node_map WHERE hostname=p_from_host AND port=p_from_port AND status='active';
 IF n<>1 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source endpoint needs exactly one active node registration'; END IF;
 SELECT count(*),min(node_id) INTO n,dst FROM partdist.node_map WHERE hostname=p_to_host AND port=p_to_port AND status='active';
 IF n<>1 OR src=dst OR current_setting('pg_raft.coordinator_node_id')::integer IN(src,dst) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica move requires two distinct active worker identities';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM pg_dist_node WHERE nodename=p_to_host AND nodeport=p_to_port AND isactive AND hasmetadata AND noderole='primary') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='target worker registration or metadata synchronization is incomplete',HINT='Finish add-node with the original endpoint before preparing a replica.';
 END IF;
 SELECT hostname,port INTO STRICT coord FROM partdist.node_map WHERE node_id=current_setting('pg_raft.coordinator_node_id')::integer;
 local_obs:=partdist.node_admission_observation();
 target_obs:=partdist.node_exec(dst,'SELECT partdist.node_admission_observation()::text')::jsonb;
 PERFORM partdist.node_admission_check_observation(local_obs,target_obs,'replica target');
 IF target_obs->'nodes' IS DISTINCT FROM local_obs->'nodes'
    OR target_obs->'shards' IS DISTINCT FROM local_obs->'shards'
    OR (target_obs->>'groups')::integer +
       (SELECT count(*) FROM unnest(bucket.sids) AS requested(gid)
        WHERE NOT (target_obs->'group_ids' @> jsonb_build_array(requested.gid)))
       > (target_obs->>'max_groups')::integer THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica target metadata or group capacity is insufficient',
   HINT='Synchronize metadata through the coordinator and provide enough Raft group slots before retrying. Existing unrelated shards are preserved.';
 END IF;
 target_ident:=partdist.pg_raft_registered_node_identity(dst);
 IF target_ident->>'state' IS DISTINCT FROM 'active'
    OR target_obs->'identity'->>'node_id' IS DISTINCT FROM dst::text
    OR target_obs->'identity'->>'incarnation' IS DISTINCT FROM target_ident->>'incarnation'
    OR target_obs->'identity'->>'system_identifier' IS DISTINCT FROM target_ident->>'system_identifier' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica target endpoint identity is not the committed active node';
 END IF;
 -- Fail before reserving an invitation or creating any target storage when
 -- an existing table cannot later satisfy the required activation protocol.
 FOREACH g IN ARRAY bucket.sids LOOP
  PERFORM partdist.replica_move_activation_preflight(g,dst);
 END LOOP;
 key:=format('move:%s:%s:%s:%s',bucket.colocationid,bucket.minv,src,dst);
 PERFORM partdist.scale_operation_note_remote(key,'move_replica',src,dst,bucket.sids,'intent','confirmed',
  jsonb_build_object('source_node',src,'target_node',dst,'shards',bucket.sids));
 -- First establish immutable invitations and committed schema for ALL shards.
 FOREACH g IN ARRAY bucket.sids LOOP
  intent:=nullif(partdist.addr_exec(coord.hostname,coord.port,format('SELECT coalesce((SELECT to_jsonb(i)::text FROM partdist.replica_move_intent i WHERE operation_key=%L AND group_id=%s),''null'')',key,g)),'null')::jsonb;
  leader:=partdist.group_leader_now(g,ARRAY[src,dst]);
  IF leader IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica preparation is waiting for a current group leader',
    HINT='Retain the original operation and both replicas, restore quorum, and retry the same endpoints.';
  END IF;
  origin:=coalesce((intent->>'source_leader')::integer,leader);
  IF intent IS NOT NULL AND leader IS DISTINCT FROM (intent->>'source_leader')::integer THEN
   -- Only a sealed admission can outlive its baseline source's leadership.
   -- STAGING without that receipt still needs the original authenticated
   -- prefix source; never reinterpret its partial import as a fresh origin.
   current_ident:=partdist.node_exec(dst,format('SELECT partdist.pg_raft_local_incarnation_status(%s)::text',g))::jsonb;
   answer:=NULL;
   IF current_ident->>'status'='never_seen' THEN
    -- Reservation verifies quorum, the original UUID, absence of storage
    -- requests and the target incarnation before accepting another sender.
    origin:=leader;
   ELSIF current_ident->>'state' IN ('staging','active') THEN
    answer:=partdist.node_exec(dst,format(
     'SELECT partdist.pg_raft_group_learner_admission_status(%s,%s,%L::uuid)::text',
     g,origin,intent->>'invitation'))::jsonb;
   END IF;
   IF origin<>leader AND answer->>'state' IS DISTINCT FROM 'admission_recorded' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica preparation source changed before durable admission',
     DETAIL=format('operation=%s group=%s original_source=%s current_leader=%s',key,g,origin,leader),
     HINT='Preserve the invitation and both copies. Before admission is sealed, resume after verified leadership returns to the original baseline source; do not rebind or overwrite that origin.';
   END IF;
  END IF;
  members:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_membership_status(%s)::text',g))::jsonb;
  IF members->>'role' IS DISTINCT FROM 'leader' OR members->>'phase' IS DISTINCT FROM 'stable'
     OR NOT(members->'committed_voters' @> to_jsonb(ARRAY[src]))
     OR members->'committed_voters' @> to_jsonb(ARRAY[dst]) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica preparation requires the source in the stable voting set and the target not yet voting',
    HINT='Inspect the original membership request; a previously promoted target must resume membership/routing stages rather than create another baseline.';
  END IF;
  IF origin<>leader AND NOT(members->'learners' @> to_jsonb(ARRAY[dst])) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='current configuration no longer contains the originally admitted learner',
    HINT='Retain its storage and invitation. Reconcile the committed membership history before retrying; a previous admission cannot authorize a new invitation.';
  END IF;
  source_ident:=partdist.pg_raft_registered_node_identity(origin);
  invitation:=partdist.scale_operation_change_id_remote(key,g,'learner_add');
  intent:=partdist.addr_exec(coord.hostname,coord.port,format('SELECT partdist.replica_move_reserve(%L,%s,%s,%L::jsonb,%L::jsonb,%L::uuid)::text',
   key,g,origin,source_ident::text,target_ident::text,invitation))::jsonb;
  IF intent IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica intent reservation outcome is unknown'; END IF;
  IF NOT(members->'learners' @> to_jsonb(ARRAY[dst])) THEN
   PERFORM partdist.replica_move_prepare_request(key,g,'invite');
  END IF;
  storage:=partdist.replica_move_prepare_request(key,g,'storage');
  IF storage->>'state' IS NULL OR storage->>'state' NOT IN ('empty_schema_prepared','previously_admitted_storage') THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='target schema preparation did not produce a verified receipt';
  END IF;
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(key,'move_replica',src,dst,bucket.sids,'target_prepared','confirmed',jsonb_build_object('shards',bucket.sids));
 FOREACH g IN ARRAY bucket.sids LOOP
  current_ident:=partdist.node_exec(dst,format('SELECT partdist.pg_raft_local_incarnation_status(%s)::text',g))::jsonb;
  IF current_ident->>'state' IS DISTINCT FROM 'active' THEN
   answer:=partdist.replica_move_prepare_request(key,g,'baseline');
   IF answer->>'state' IS DISTINCT FROM 'baseline_committed' THEN
    step:='baseline_pending';detail:=jsonb_build_object('operation_key',key,'group_id',g,'progress',answer,'retry_same_request',true,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
   END IF;
   PERFORM partdist.replica_move_prepare_request(key,g,'restore');
  END IF;
  answer:=partdist.replica_move_prepare_request(key,g,'admit');
  IF answer->>'state' IS DISTINCT FROM 'learner_admitted' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='learner admission remains unconfirmed'; END IF;
  answer:=partdist.replica_move_prepare_request(key,g,'verify');
  IF answer->>'state'='learner_apply_pending' THEN
   step:='baseline_pending';detail:=jsonb_build_object('operation_key',key,'group_id',g,'progress',answer,
    'retry_same_request',true,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
  END IF;
  IF answer->>'state' IS DISTINCT FROM 'learner_verified' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='learner recovery remains unconfirmed'; END IF;
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(key,'move_replica',src,dst,bucket.sids,'baseline_replayed','confirmed',jsonb_build_object('shards',bucket.sids));
 FOREACH g IN ARRAY bucket.sids LOOP
  pre:=partdist.replica_restart_record_remote(key,g,'pre');
  boot:=partdist.node_exec(dst,'SELECT pg_postmaster_start_time()::text');
  IF boot::timestamptz<=(pre->>'pre_boot')::timestamptz THEN all_ready:=false;
  ELSE
   post:=partdist.replica_restart_record_remote(key,g,'post');
   IF post->>'state' IS DISTINCT FROM 'restarted_observed' THEN all_ready:=false; END IF;
  END IF;
 END LOOP;
 IF NOT all_ready THEN
  step:='await_target_restart';detail:=jsonb_build_object('operation_key',key,'target_node',dst,
   'instruction','Stop and start the target with pg_ctl during its maintenance window, then repeat the identical preparation request.',
   'voting_granted',false,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
 END IF;
 IF partdist.node_exec(dst,'SELECT (partdist.node_recovery_ready() AND partdist.demux_is_ready())::text')::boolean IS DISTINCT FROM true THEN
  step:='target_recovery_pending';detail:=jsonb_build_object('operation_key',key,'target_node',dst,
   'retry_same_request',true,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
 END IF;
 PERFORM partdist.scale_operation_note_remote(key,'move_replica',src,dst,bucket.sids,'restart_verified','confirmed',jsonb_build_object('shards',bucket.sids));
 PERFORM partdist.scale_operation_note_remote(key,'move_replica',src,dst,bucket.sids,'learner_ready','confirmed',jsonb_build_object('shards',bucket.sids));
 step:='learner_ready';detail:=jsonb_build_object('operation_key',key,'target_node',dst,'shards',bucket.sids,
  'voting_granted',false,'source_cleanup_allowed',false);RETURN NEXT;
END $fn$;
REVOKE ALL ON FUNCTION shardpg.prepare_replica_move(text,text,integer,text,integer) FROM PUBLIC;
