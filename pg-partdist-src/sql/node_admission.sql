-- Product node admission. Address discovery, node authentication and voting
-- membership are distinct transitions. No ALTER SYSTEM / peers mutation.
-- Every independently committed request has a durable, immutable UUID.
CREATE TABLE IF NOT EXISTS partdist.node_admission_intent (
 operation_key text PRIMARY KEY REFERENCES partdist.scale_operation(operation_key),
 identity jsonb NOT NULL,
 hostname text NOT NULL,
 port integer NOT NULL CHECK (port BETWEEN 1 AND 65535),
 stage_id uuid NOT NULL DEFAULT gen_random_uuid(),
 address_id uuid NOT NULL DEFAULT gen_random_uuid(),
 activate_id uuid NOT NULL DEFAULT gen_random_uuid(),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON partdist.node_admission_intent FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.node_admission_reserve(p_key text,p_identity jsonb,p_host text,p_port integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE old partdist.node_admission_intent%ROWTYPE;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node admission intent requires the coordinator superuser';
 END IF;
 IF p_identity IS NULL OR jsonb_typeof(p_identity)<>'object'
    OR (SELECT count(*) FROM jsonb_object_keys(p_identity))<>4
    OR NOT(p_identity ?& ARRAY['cluster_uuid','node_id','system_identifier','incarnation'])
    OR p_identity->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR p_host IS NULL OR p_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
    OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535
    OR NOT EXISTS(SELECT 1 FROM partdist.scale_operation o WHERE o.operation_key=p_key
     AND o.operation_kind='add_node' AND o.target_node=(p_identity->>'node_id')::integer)
    OR p_key IS DISTINCT FROM format('add:%s:%s:%s',p_identity->>'cluster_uuid',p_identity->>'node_id',p_identity->>'incarnation') THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='node admission intent does not match the durable scale operation';
 END IF;
 IF current_setting('fsync')<>'on' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission journal requires fsync'; END IF;
 PERFORM set_config('synchronous_commit','on',true);
 INSERT INTO partdist.node_admission_intent(operation_key,identity,hostname,port)
 VALUES(p_key,p_identity,p_host,p_port) ON CONFLICT DO NOTHING;
 SELECT * INTO STRICT old FROM partdist.node_admission_intent WHERE operation_key=p_key;
 IF old.identity IS DISTINCT FROM p_identity OR old.hostname<>p_host OR old.port<>p_port THEN
  RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='node admission retry changed identity or endpoint',
   HINT='Use the original node identity and endpoint; do not replace its data directory or rewrite the intent.';
 END IF;
 RETURN to_jsonb(old);
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_admission_reserve(text,jsonb,text,integer) FROM PUBLIC;

-- Include real runtime slots and local schema reservations. Independently
-- admitted learners may have no legacy raft_group row. Retired copies with
-- no runtime slot retain their history without reserving a new slot.
CREATE OR REPLACE FUNCTION partdist.node_group_capacity()
RETURNS jsonb LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $q$
 WITH catalog_groups AS MATERIALIZED (
  SELECT group_id::bigint AS id FROM partdist.raft_group WHERE group_id>0
  UNION SELECT global_shard_id::bigint FROM partdist.shard_identity
 ), occupied AS (
  SELECT 0::bigint AS id
  UNION SELECT group_id::bigint FROM partdist.pg_raft_group_status()
  UNION SELECT id FROM catalog_groups
   WHERE partdist.pg_raft_local_incarnation_status(id)->>'state' IS DISTINCT FROM 'retired'
 ), inventory AS (SELECT array_agg(id ORDER BY id) AS ids FROM occupied)
 SELECT jsonb_build_object('group_ids',ids,'groups',cardinality(ids),
  'max_groups',current_setting('pg_raft.max_groups')::integer,
  'free_groups',current_setting('pg_raft.max_groups')::integer-cardinality(ids))
 FROM inventory
$q$;
REVOKE ALL ON FUNCTION partdist.node_group_capacity() FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.node_admission_observation()
RETURNS jsonb LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $q$
SELECT partdist.node_metadata_observation() || jsonb_build_object(
 'protocol',1,'binary',partdist.replica_binary_format(),'in_recovery',pg_is_in_recovery(),
 'node_id',current_setting('pg_raft.node_id'),'coordinator_id',current_setting('pg_raft.coordinator_node_id'),
 'raft_enabled',current_setting('pg_raft.raft_enabled'),
 'max_prepared',current_setting('max_prepared_transactions')::integer,
 'max_workers',current_setting('max_worker_processes')::integer,
 'apply_workers',(SELECT count(*) FROM pg_stat_activity WHERE backend_type='pg_raft apply'),
 'max_groups',capacity->'max_groups','groups',capacity->'groups',
 'group_ids',capacity->'group_ids',
 'vacu_pending',partdist.dtx_pending_count(),
 'coordinator_pending',(SELECT count(*) FROM partdist.dtx_coord_tx),
 'service',partdist.pg_raft_service_connectivity())
 FROM (SELECT partdist.node_group_capacity() AS capacity) observed
$q$;
REVOKE ALL ON FUNCTION partdist.node_admission_observation() FROM PUBLIC;

-- Report the specific incompatible field before reserving or sending a change.
CREATE OR REPLACE FUNCTION partdist.node_admission_check_observation(p_local jsonb,p_remote jsonb,p_label text)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE field text; ident jsonb:=p_remote->'identity';
BEGIN
 FOREACH field IN ARRAY ARRAY['protocol','binary','versions','user','database','coordinator_id'] LOOP
  IF p_remote->field IS NULL OR p_remote->field IS DISTINCT FROM p_local->field THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node preflight failed at %s: %s differs',p_label,field),
    DETAIL=format('expected=%s observed=%s',p_local->field,p_remote->field),
    HINT='Check the endpoint, authenticated role/database, matching extensions, PostgreSQL build and coordinator configuration before retrying.';
  END IF;
 END LOOP;
 IF ident->>'state' IS NULL OR ident->>'state' NOT IN ('active','staging','not_admitted')
    OR ident->>'node_id' IS DISTINCT FROM p_remote->>'node_id'
    OR ident->>'cluster_uuid' IS DISTINCT FROM p_local->'identity'->>'cluster_uuid'
    OR ident->'genesis' IS DISTINCT FROM p_local->'identity'->'genesis' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node preflight failed at %s: persistent identity or common certificate differs',p_label),
   HINT='Preserve identity, RLI and control history. A retired or historical node requires controlled rejoin; never regenerate missing history.';
 END IF;
 FOREACH field IN ARRAY ARRAY['superuser','hooks'] LOOP
  IF p_remote->>field IS DISTINCT FROM 'true' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node preflight failed at %s: %s is not ready',p_label,field),
    HINT='Use the intended administrator and install/restart the matching Citus VACU hooks.';
  END IF;
 END LOOP;
 FOREACH field IN ARRAY ARRAY['fsync','full_page_writes','vacu','raft_enabled'] LOOP
  IF p_remote->>field IS DISTINCT FROM 'on' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node preflight failed at %s: %s must be on',p_label,field),
    HINT='Correct the named configuration and restart if required; business transactions must retain the VACU first-shard flow.';
  END IF;
 END LOOP;
 IF p_remote->>'prepared' IS DISTINCT FROM '0' OR p_remote->>'vacu_pending' IS DISTINCT FROM '0'
    OR p_remote->>'coordinator_pending' IS DISTINCT FROM '0' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node preflight failed at %s: unresolved transactions',p_label),
   DETAIL=format('PG prepared=%s VACU pending=%s coordinator registrations=%s',
    p_remote->>'prepared',p_remote->>'vacu_pending',p_remote->>'coordinator_pending'),
   HINT='Restore transaction recovery and verify decisions; do not manually delete pending state.';
 END IF;
 IF p_remote->>'in_recovery' IS DISTINCT FROM 'false' OR coalesce((p_remote->>'max_prepared')::integer,0)<=0
    OR coalesce((p_remote->>'max_workers')::integer,0)<3 OR p_remote->>'apply_workers' IS DISTINCT FROM '1'
    OR jsonb_typeof(p_remote->'group_ids') IS DISTINCT FROM 'array'
    OR (p_remote->>'groups')::integer IS DISTINCT FROM jsonb_array_length(p_remote->'group_ids')
    OR coalesce((p_remote->>'max_groups')::integer,0)<coalesce((p_remote->>'groups')::integer,0) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node preflight failed at %s: recovery mode or configured process/group capacity',p_label),
   DETAIL=format('recovery=%s max_prepared=%s max_workers=%s apply_workers=%s groups=%s/%s',p_remote->>'in_recovery',p_remote->>'max_prepared',p_remote->>'max_workers',p_remote->>'apply_workers',p_remote->>'groups',p_remote->>'max_groups'),
   HINT='Use a writable instance, enable prepared transactions and reserve worker/group capacity; inspect startup logs for missing background processes.';
 END IF;
 IF p_remote->'service'->>'ok' IS DISTINCT FROM 'true' OR p_remote->'service'->>'uses_server_credentials' IS DISTINCT FROM 'true' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node preflight failed at %s: server authentication/connectivity',p_label),
   DETAIL=format('reason=%s',p_remote->'service'->>'reason'),
   HINT='Check the actual PostgreSQL service PGPASSFILE, its file permissions, pg_hba.conf and listening port. Client credentials alone do not configure service connections.';
 END IF;
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_admission_check_observation(jsonb,jsonb,text) FROM PUBLIC;

-- Only fixed operations, executed on a fresh authenticated control-leader
-- connection. The independent journal is marked unknown BEFORE transmission.
CREATE OR REPLACE FUNCTION partdist.node_admission_request(p_key text,p_action text,p_identity jsonb,p_host text,p_port integer,p_request uuid)
RETURNS bigint LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE leader integer; command text; raw text; why text; code text; remote_detail text; remote_hint text; phase text; idx bigint;
 node integer:=(p_identity->>'node_id')::integer;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node admission request requires the coordinator superuser';
 END IF;
 IF node > 32767 AND p_action IN ('stage','activate','learner','promote') THEN
  RAISE EXCEPTION USING ERRCODE='0A000',
   MESSAGE='node IDs above 32767 require a signed-GXID VACU transaction and recovery upgrade',
   HINT='Choose a node ID in 1..32767; preserve existing high-ID node data and pending requests.';
 END IF;
 CASE p_action
 WHEN 'stage' THEN command:=format('SELECT partdist.pg_raft_stage_node_identity(%s,%L,%L::uuid,%L::uuid)::text',node,p_identity->>'system_identifier',p_identity->>'incarnation',p_request);
 WHEN 'address' THEN command:=format('SELECT partdist.pg_raft_register_node_address(%s,%L,%L::uuid,%L,%s,%L::uuid)::text',node,p_identity->>'system_identifier',p_identity->>'incarnation',p_host,p_port,p_request);
 WHEN 'activate' THEN command:=format('SELECT partdist.pg_raft_activate_node_identity(%s,%L,%L::uuid,%L::uuid)::text',node,p_identity->>'system_identifier',p_identity->>'incarnation',p_request);
 WHEN 'learner' THEN command:=format('SELECT partdist.pg_raft_control_add_learner(%s,%L::uuid)::text',node,p_request);
 WHEN 'promote' THEN command:=format('SELECT partdist.pg_raft_control_promote_learner(%s,%L::uuid)::text',node,p_request);
 WHEN 'finalize' THEN command:=format('SELECT partdist.pg_raft_control_finalize(%L::uuid)::text',p_request);
 ELSE RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='unknown fixed node admission action';
 END CASE;
 phase:=CASE WHEN p_action IN ('stage','address','activate') THEN 'address_registered' WHEN p_action='learner' THEN 'learner_ready' ELSE 'membership_committed' END;
 PERFORM partdist.scale_operation_note_remote(p_key,'add_node',NULL,node,'{}',phase,'unknown',jsonb_build_object('action',p_action,'request_id',p_request));
 leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
 IF coalesce(leader,0)<=0 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission paused: no control leader',HINT='Restore quorum and repeat the same add_node endpoint; existing request IDs are retained.'; END IF;
 BEGIN
  raw:=partdist.node_exec(leader,command);
 EXCEPTION WHEN OTHERS THEN
  GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE,why=MESSAGE_TEXT,
    remote_detail=PG_EXCEPTION_DETAIL,remote_hint=PG_EXCEPTION_HINT;
  -- These fixed RPCs contain identity/endpoint values, never a connection
  -- string or password. Retain bounded error fields, excluding SQL context.
  why:=jsonb_build_object('message',left(why,800),'detail',left(remote_detail,1200),
                         'hint',left(remote_hint,800))::text;
 END;
 IF p_action IN ('stage','address','activate') THEN
  IF raw IS NOT NULL AND (raw::jsonb)->>'state'='control_committed' THEN idx:=(raw::jsonb->>'control_index')::bigint; END IF;
 ELSIF raw ~ '^[1-9][0-9]*$' THEN idx:=raw::bigint;
 END IF;
 IF coalesce(idx,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node admission phase %s is pending or its outcome is unknown',p_action),
   DETAIL=format('operation=%s request=%s leader=%s SQLSTATE=%s reason=%s',p_key,p_request,leader,coalesce(code,'none'),coalesce(why,'no committed index acknowledged')),
   HINT='Preserve the node and journal. Check connectivity, durable control history and learner progress; retry add_node with the identical endpoint. The original UUID is reused, including after a lost reply.';
 END IF;
 RETURN idx;
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_admission_request(text,text,jsonb,text,integer,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION shardpg.add_node(p_host text,p_port integer)
RETURNS TABLE(step text,detail text,secs integer) LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE started timestamptz:=clock_timestamp(); deadline timestamptz; coord record; local_obs jsonb; target jsonb;
 ident jsonb; registered jsonb; intent jsonb; members jsonb; remote_members jsonb; peer jsonb; peer_obs jsonb;
 node integer; voter integer; catchup_leader integer; key text; idx bigint; learner uuid; promote uuid; metadata record;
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
 IF (target->'identity'->>'node_id')::integer > 32767 OR
    current_setting('pg_raft.node_id')::integer > 32767 OR
    EXISTS (SELECT 1 FROM partdist.node_map WHERE node_id > 32767 AND status <> 'removed') THEN
  RAISE EXCEPTION USING ERRCODE='0A000',
   MESSAGE='node IDs above 32767 are not supported by the current VACU transaction and recovery protocol',
   HINT='Choose a new node ID in 1..32767. Preserve existing high-ID nodes and their data until a complete signed-GXID compatibility upgrade is available.';
 END IF;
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
  -- Drive the exact retained control prefix through the real peer reader
  -- handshake and ordinary replication; shipped bytes never grant a vote.
  catchup_leader:=(members->>'leader_node')::integer;
  IF coalesce(catchup_leader,0)<=0 THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission catch-up has no control leader',
    HINT='Restore the control majority and retry the original node endpoint and request.';
  END IF;
  PERFORM partdist.node_exec(catchup_leader,format('SELECT partdist.pg_raft_control_catchup(%s)::text',node));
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
 -- Wait until the target has applied the coordinator's committed FINAL configuration;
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
REVOKE ALL ON FUNCTION shardpg.add_node(text,integer) FROM PUBLIC;
COMMENT ON FUNCTION shardpg.add_node(text,integer) IS 'Standalone coordinator command: verified node identity/address, nonvoting learner catch-up, durable JOINT/FINAL, then fixed Citus metadata sync. Repeat the same endpoint after partial completion or an unknown reply. Does not migrate shards.';
