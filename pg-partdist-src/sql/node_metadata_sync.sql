-- This is the fixed Citus metadata phase of node addition. It does not grant
-- Raft membership, provision a replica, move business data or authorize cleanup.
CREATE OR REPLACE FUNCTION partdist.dtx_assert_metadata_command() RETURNS void
AS '$libdir/pg_partdist', 'partdist_dtx_assert_metadata_command' LANGUAGE C VOLATILE;
REVOKE ALL ON FUNCTION partdist.dtx_assert_metadata_command() FROM PUBLIC;

-- Rebuildable address projection, authorized by the committed identity ledger
-- and a fresh authenticated observation of that exact PostgreSQL instance.
-- It conveys no vote, group admission, route, or replica cleanup permission.
CREATE OR REPLACE FUNCTION partdist.reconcile_registered_node_address(p_node integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE v_identity jsonb; v_remote jsonb; v_old partdist.node_map%ROWTYPE;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node address reconciliation requires superuser';
 END IF;
 v_identity:=partdist.pg_raft_registered_node_identity(p_node);
 IF v_identity IS NULL OR v_identity->>'state'<>'active' OR coalesce(v_identity->>'hostname','')=''
    OR (v_identity->>'port')::integer NOT BETWEEN 1 AND 65535 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='committed active node address is unavailable';
 END IF;
 v_remote:=partdist.addr_exec(v_identity->>'hostname',(v_identity->>'port')::integer,
  'SELECT partdist.pg_raft_node_identity_status()::text')::jsonb;
 IF v_remote->>'state' IS DISTINCT FROM 'active'
    OR v_remote->>'node_id' IS DISTINCT FROM v_identity->>'node_id'
    OR v_remote->>'cluster_uuid' IS DISTINCT FROM v_identity->>'cluster_uuid'
    OR v_remote->>'system_identifier' IS DISTINCT FROM v_identity->>'system_identifier'
    OR v_remote->>'incarnation' IS DISTINCT FROM v_identity->>'incarnation' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node address does not resolve to its committed active identity';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,p_node+1);
 SELECT * INTO v_old FROM partdist.node_map WHERE node_id=p_node FOR UPDATE;
 IF FOUND AND (v_old.hostname IS DISTINCT FROM v_identity->>'hostname' OR v_old.port IS DISTINCT FROM (v_identity->>'port')::integer) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='existing node-map endpoint conflicts with committed node identity',
   HINT='Preserve the conflicting mapping and history; do not overwrite a different node or reuse its identifier.';
 END IF;
 IF EXISTS(SELECT 1 FROM partdist.node_map WHERE node_id<>p_node AND hostname=v_identity->>'hostname' AND port=(v_identity->>'port')::integer) THEN
  RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='committed node endpoint is mapped to another node ID';
 END IF;
 INSERT INTO partdist.node_map(node_id,hostname,port,status,last_heartbeat)
 VALUES(p_node,v_identity->>'hostname',(v_identity->>'port')::integer,'active',clock_timestamp())
 ON CONFLICT(node_id) DO UPDATE SET status='active',last_heartbeat=EXCLUDED.last_heartbeat
 WHERE node_map.status<>'active';
 RETURN v_identity;
END $fn$;
REVOKE ALL ON FUNCTION partdist.reconcile_registered_node_address(integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.node_metadata_observation()
RETURNS jsonb LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $q$
SELECT jsonb_build_object(
 'identity',partdist.pg_raft_node_identity_status(),
 'user',current_user,'database',current_database(),
 'superuser',EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper),
 'coordinator',citus_is_coordinator(),
 'vacu',current_setting('shardpg.first_shard_coordinator',true),
 'hooks',partdist.dtx_router_hooks_ready(),
 'fsync',current_setting('fsync'),'full_page_writes',current_setting('full_page_writes'),
 'prepared',(SELECT count(*) FROM pg_prepared_xacts),
 'versions',(SELECT jsonb_object_agg(extname,extversion) FROM pg_extension WHERE extname IN ('citus','pg_raft','pg_partdist')),
 'nodes',coalesce((SELECT jsonb_agg(jsonb_build_array(nodeid,groupid,nodename,nodeport,noderole,isactive,hasmetadata,metadatasynced) ORDER BY nodeid) FROM pg_dist_node),'[]'::jsonb),
 'shards',coalesce((SELECT jsonb_agg(jsonb_build_array(s.shardid,n.nspname,c.relname,s.shardstorage,s.shardminvalue,s.shardmaxvalue,p.partmethod,p.repmodel,p.colocationid,column_to_column_name(p.logicalrelid,p.partkey)) ORDER BY s.shardid)
  FROM pg_dist_shard s JOIN pg_class c ON c.oid=s.logicalrelid JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_dist_partition p ON p.logicalrelid=c.oid),'[]'::jsonb))
$q$;
REVOKE ALL ON FUNCTION partdist.node_metadata_observation() FROM PUBLIC;

-- Invoked in its OWN fresh coordinator connection. Only these fixed
-- Citus calls may use native Citus commit. Reference/replicated tables are
-- rejected: activation can copy their data and is outside this exception.
CREATE OR REPLACE FUNCTION partdist.node_metadata_command(
 p_action text,p_host text,p_port integer,p_identity jsonb,p_user text,p_database text)
RETURNS text LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE v_node integer; v_registered jsonb; v_coord record; v_existing record; v_remote jsonb; v_local jsonb; v_members jsonb;
BEGIN
 PERFORM partdist.dtx_assert_metadata_command();
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR current_user::text IS DISTINCT FROM p_user OR current_database()::text IS DISTINCT FROM p_database
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='metadata command requires the authenticated coordinator connection';
 END IF;
 IF p_action NOT IN ('coordinator','register','sync','remove') OR p_action IS NULL THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='unknown fixed metadata command';
 END IF;
 IF p_action='remove' THEN
  -- The control removal, local drain seal and identity retirement precede
  -- this metadata-only action. Never copy, delete or migrate business data.
  IF current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata removal requires fsync and full_page_writes';
  END IF;
  PERFORM set_config('synchronous_commit','on',true);
  LOCK TABLE pg_catalog.pg_dist_partition IN SHARE MODE;
  PERFORM partdist.node_removal_metadata_guard(p_identity,p_host,p_port);
  SELECT * INTO v_existing FROM pg_dist_node WHERE nodename=p_host AND nodeport=p_port;
  IF FOUND THEN
   IF v_existing.groupid=0 OR v_existing.noderole<>'primary' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata removal cannot remove a coordinator or secondary endpoint';
   END IF;
   PERFORM set_config('shardpg.first_shard_coordinator','off',true);
   PERFORM set_config('citus.metadata_sync_mode','transactional',true);
   PERFORM citus_remove_node(p_host,p_port);
  END IF;
  RETURN 'completed';
 END IF;
 v_node:=(p_identity->>'node_id')::integer;
 v_registered:=partdist.pg_raft_registered_node_identity(v_node);
 IF v_registered IS NULL OR v_registered->>'state'<>'active'
    OR v_registered->>'hostname' IS DISTINCT FROM p_host OR (v_registered->>'port')::integer IS DISTINCT FROM p_port
    OR v_registered->>'cluster_uuid' IS DISTINCT FROM p_identity->>'cluster_uuid'
    OR v_registered->>'system_identifier' IS DISTINCT FROM p_identity->>'system_identifier'
    OR v_registered->>'incarnation' IS DISTINCT FROM p_identity->>'incarnation' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata command target is not the committed active node identity';
 END IF;
 v_members:=partdist.pg_raft_membership_status(0);
 IF v_members->>'phase'<>'stable' OR NOT(v_members->'committed_voters' @> to_jsonb(ARRAY[v_node])) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='fixed metadata command requires the committed stable control voter';
 END IF;
 IF current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata persistence requires fsync and full_page_writes';
 END IF;
 PERFORM set_config('synchronous_commit','on',true);
 IF EXISTS(SELECT 1 FROM pg_prepared_xacts) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='prepared transactions prevent metadata registration';
 END IF;
 -- Prevent a concurrent reference-table definition crossing this fixed phase.
 LOCK TABLE pg_catalog.pg_dist_partition IN SHARE MODE;
 IF EXISTS(SELECT 1 FROM pg_dist_partition WHERE partmethod='n' AND repmodel='t') THEN
  RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='reference-table activation requires a VACU data-copy protocol',
   HINT='This metadata-only phase does not copy reference-table data. Keep the operation pending until reference-table migration is implemented.';
 END IF;
 SELECT hostname,port INTO v_coord FROM partdist.node_map
 WHERE node_id=current_setting('pg_raft.coordinator_node_id')::integer AND status='active';
 IF v_coord.hostname IS NULL THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='active coordinator endpoint is unavailable';
 END IF;
 -- A process-local setting is confined to this independently committed fixed
 -- metadata command. No caller-provided SQL or business relation is executed.
 PERFORM set_config('shardpg.first_shard_coordinator','off',true);
 PERFORM set_config('citus.metadata_sync_mode','transactional',true);
 IF p_action='coordinator' THEN
  SELECT * INTO v_existing FROM pg_dist_node WHERE groupid=0 AND noderole='primary';
  IF FOUND THEN
   IF v_existing.nodename<>v_coord.hostname OR v_existing.nodeport<>v_coord.port OR NOT v_existing.isactive THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='existing Citus coordinator endpoint conflicts with management identity';
   END IF;
  ELSE
   PERFORM citus_set_coordinator_host(v_coord.hostname,v_coord.port);
  END IF;
 ELSE
  SELECT * INTO v_existing FROM pg_dist_node WHERE nodename=p_host AND nodeport=p_port;
  IF FOUND AND (v_existing.noderole<>'primary' OR NOT v_existing.isactive OR v_existing.groupid=0) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='existing Citus target is inactive, secondary or coordinator; automatic activation is refused';
  END IF;
  IF p_action='register' THEN
   IF NOT FOUND THEN PERFORM citus_add_node(p_host,p_port); END IF;
  ELSE
   IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='Citus target registration is not committed'; END IF;
   v_remote:=partdist.addr_exec(p_host,p_port,'SELECT partdist.node_metadata_observation()::text')::jsonb;
   v_local:=partdist.node_metadata_observation();
   IF NOT v_existing.hasmetadata OR NOT v_existing.metadatasynced
      OR v_remote->'nodes' IS DISTINCT FROM v_local->'nodes'
      OR v_remote->'shards' IS DISTINCT FROM v_local->'shards' THEN
    PERFORM start_metadata_sync_to_node(p_host,p_port);
   END IF;
  END IF;
 END IF;
 RETURN 'completed';
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_metadata_command(text,text,integer,jsonb,text,text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION shardpg.sync_node_metadata(p_host text,p_port integer)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE
SET search_path=pg_catalog,partdist AS $fn$
DECLARE
 v_target jsonb; v_local jsonb; v_registered jsonb; v_before jsonb; v_after jsonb;
 v_members jsonb; v_coord record; v_node integer; v_key text; v_stage text;
 v_error text; v_code text; v_remote_detail text; v_remote_hint text; v_raw text; v_action text; v_ok boolean; v_fresh jsonb; v_target_members jsonb; v_note_stage text; v_peer jsonb; v_peer_observation jsonb;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node metadata reconciliation must connect to the Citus coordinator';
 END IF;
 IF p_host IS NULL OR p_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$' OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='invalid metadata target endpoint';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,1);
 SELECT hostname,port INTO v_coord FROM partdist.node_map
 WHERE node_id=current_setting('pg_raft.coordinator_node_id')::integer AND status='active';
 IF v_coord.hostname IS NULL THEN RAISE EXCEPTION 'active coordinator address is unavailable'; END IF;
 v_stage:='identity_preflight';
 v_local:=partdist.node_metadata_observation();
 v_target:=partdist.addr_exec(p_host,p_port,'SELECT partdist.node_metadata_observation()::text')::jsonb;
 v_node:=(v_target->'identity'->>'node_id')::integer;
 v_registered:=partdist.pg_raft_registered_node_identity(v_node);
 IF v_node=current_setting('pg_raft.node_id')::integer OR v_registered IS NULL
    OR v_registered->>'state'<>'active' OR v_target->'identity'->>'state'<>'active'
    OR v_registered->>'hostname' IS DISTINCT FROM p_host OR (v_registered->>'port')::integer IS DISTINCT FROM p_port
    OR v_registered->>'cluster_uuid' IS DISTINCT FROM v_target->'identity'->>'cluster_uuid'
    OR v_registered->>'system_identifier' IS DISTINCT FROM v_target->'identity'->>'system_identifier'
    OR v_registered->>'incarnation' IS DISTINCT FROM v_target->'identity'->>'incarnation'
    OR v_target->>'user' IS DISTINCT FROM current_user::text OR v_target->>'database' IS DISTINCT FROM current_database()::text
    OR v_target->>'superuser' IS DISTINCT FROM 'true' OR v_target->>'prepared' IS DISTINCT FROM '0'
    OR v_local->>'prepared' IS DISTINCT FROM '0' OR v_target->>'vacu' IS DISTINCT FROM 'on' OR v_local->>'vacu' IS DISTINCT FROM 'on'
    OR v_target->>'hooks' IS DISTINCT FROM 'true' OR v_local->>'hooks' IS DISTINCT FROM 'true'
    OR v_target->'versions' IS DISTINCT FROM v_local->'versions'
    OR v_target->>'fsync' IS DISTINCT FROM 'on' OR v_local->>'fsync' IS DISTINCT FROM 'on'
    OR v_target->>'full_page_writes' IS DISTINCT FROM 'on' OR v_local->>'full_page_writes' IS DISTINCT FROM 'on' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata preflight failed: identity, address, authentication, VACU hooks, versions or prepared transactions disagree',
   HINT='Inspect node_metadata_observation on both endpoints and the committed registered identity; no metadata registration was attempted.';
 END IF;
 v_members:=partdist.pg_raft_membership_status(0);
 IF v_members->>'phase'<>'stable' OR NOT (v_members->'committed_voters' @> to_jsonb(ARRAY[v_node]))
    OR v_members->'effective_old_voters' IS DISTINCT FROM v_members->'committed_voters'
    OR v_members->'effective_new_voters'<>'[]'::jsonb THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata registration requires a committed stable control voter',
   HINT='Finish authenticated learner catch-up and JOINT/FINAL using the existing request UUID before this phase.';
 END IF;
 v_key:=format('add:%s:%s:%s',v_registered->>'cluster_uuid',v_node,v_registered->>'incarnation');
 v_target_members:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_membership_status(0)::text')::jsonb;
 IF v_target_members->>'local_voter' IS DISTINCT FROM 'true' OR v_target_members->>'phase'<>'stable'
    OR v_target_members->'config_index' IS DISTINCT FROM v_members->'config_index'
    OR v_target_members->'committed_voters' IS DISTINCT FROM v_members->'committed_voters'
    OR (v_target_members->>'last_applied')::bigint < (v_members->>'config_index')::bigint THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='target has not applied the committed stable control membership';
 END IF;
 -- A later caller can reconcile completed joins from actual durable FINAL
 -- and the target's applied configuration. Observations grant no membership.
 FOREACH v_note_stage IN ARRAY ARRAY['intent','address_registered','learner_ready','membership_committed'] LOOP
  PERFORM partdist.scale_operation_note_remote(v_key,'add_node',NULL,v_node,'{}',v_note_stage,'confirmed',
   jsonb_build_object('basis','validated_final_configuration','config_index',v_members->'config_index','identity',v_target->'identity'));
 END LOOP;
 FOREACH v_action IN ARRAY ARRAY['coordinator','register','sync'] LOOP
  v_stage:='citus_'||v_action; v_error:=NULL; v_code:=NULL;
  -- Record unknown BEFORE issuing an independently committed command.
  PERFORM partdist.scale_operation_note_remote(v_key,'add_node',NULL,v_node,'{}','citus_registered','unknown',jsonb_build_object('phase',v_stage));
  BEGIN
   v_raw:=partdist.addr_exec(v_coord.hostname,v_coord.port,format(
     'SELECT partdist.node_metadata_command(%L,%L,%s,%L,%L,%L)',
      v_action,p_host,p_port,(v_target->'identity')::text,current_user,current_database()));
   IF v_raw IS DISTINCT FROM 'completed' THEN v_error:='no confirmed command response'; END IF;
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS v_code=RETURNED_SQLSTATE,v_error=MESSAGE_TEXT,
    v_remote_detail=PG_EXCEPTION_DETAIL,v_remote_hint=PG_EXCEPTION_HINT;
   v_error:=jsonb_build_object('message',left(v_error,800),'detail',left(v_remote_detail,1200),
                             'hint',left(v_remote_hint,800))::text;
  END;
  -- The issuing statement's MVCC snapshot cannot confirm an autonomous commit.
  v_fresh:=partdist.addr_exec(v_coord.hostname,v_coord.port,'SELECT partdist.node_metadata_observation()::text')::jsonb;
  SELECT count(*)=1 INTO v_ok FROM jsonb_array_elements(v_fresh->'nodes') n
   WHERE n->>2=CASE WHEN v_action='coordinator' THEN v_coord.hostname ELSE p_host END
     AND (n->>3)::integer=CASE WHEN v_action='coordinator' THEN v_coord.port ELSE p_port END
     AND n->>4='primary' AND n->>5='true'
     AND (v_action<>'coordinator' OR n->>1='0')
     AND (v_action<>'sync' OR (n->>6='true' AND n->>7='true'));
  IF v_ok IS DISTINCT FROM true THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node metadata phase %s is incomplete or its result is unknown',v_stage),
    DETAIL=format('operation=%s; SQLSTATE=%s; %s',v_key,coalesce(v_code,'none'),coalesce(v_error,'fresh metadata does not confirm the phase')),
    HINT='Inspect the operation journal, coordinator/target logs, authentication and prepared transactions; restore connectivity and repeat the same endpoint. Do not delete registration rows.';
  END IF;
  step:=v_stage;detail:=jsonb_build_object('state','observed_committed','operation_key',v_key,'reply_lost_or_error',v_error IS NOT NULL);RETURN NEXT;
 END LOOP;
 v_stage:='metadata_verification';
 v_before:=partdist.addr_exec(v_coord.hostname,v_coord.port,'SELECT partdist.node_metadata_observation()::text')::jsonb;
 v_after:=partdist.addr_exec(p_host,p_port,'SELECT partdist.node_metadata_observation()::text')::jsonb;
 IF v_after->'identity' IS DISTINCT FROM v_target->'identity' OR v_after->'nodes' IS DISTINCT FROM v_before->'nodes'
    OR v_after->'shards' IS DISTINCT FROM v_before->'shards' OR v_after->>'prepared'<>'0' OR v_before->>'prepared'<>'0'
    OR v_after->>'vacu'<>'on' OR v_before->>'vacu'<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='Citus metadata registration exists but target metadata or transaction state is not converged',
   HINT='Keep the operation pending; verify metadata and prepared transactions, then repeat the same endpoint.';
 END IF;
 -- Verify every active metadata participant, not just coordinator flags.
 FOR v_peer IN SELECT value FROM jsonb_array_elements(v_before->'nodes') LOOP
  IF v_peer->>6='true' THEN
   IF v_peer->>5<>'true' OR v_peer->>7<>'true' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='a Citus metadata participant is inactive or unsynchronized';
   END IF;
   v_peer_observation:=partdist.addr_exec(v_peer->>2,(v_peer->>3)::integer,'SELECT partdist.node_metadata_observation()::text')::jsonb;
   v_raw:=partdist.addr_exec(v_peer->>2,(v_peer->>3)::integer,
    format('SELECT partdist.reconcile_registered_node_address(%s)::text',v_node));
   IF (v_raw::jsonb - 'ledger_commit_index') IS DISTINCT FROM (partdist.pg_raft_registered_node_identity(v_node) - 'ledger_commit_index') THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata participant node address projection is not confirmed';
   END IF;
   IF v_peer_observation->'nodes' IS DISTINCT FROM v_before->'nodes'
      OR v_peer_observation->'shards' IS DISTINCT FROM v_before->'shards'
      OR v_peer_observation->>'prepared' IS DISTINCT FROM '0'
      OR v_peer_observation->>'vacu' IS DISTINCT FROM 'on'
      OR v_peer_observation->>'fsync' IS DISTINCT FROM 'on' OR v_peer_observation->>'full_page_writes' IS DISTINCT FROM 'on' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('metadata participant %s:%s has not converged',v_peer->>2,v_peer->>3);
   END IF;
  END IF;
 END LOOP;
 v_members:=partdist.pg_raft_membership_status(0);
 IF v_members->>'phase'<>'stable' OR NOT(v_members->'committed_voters' @> to_jsonb(ARRAY[v_node])) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='control membership changed during metadata synchronization';
 END IF;
 PERFORM partdist.scale_operation_note_remote(v_key,'add_node',NULL,v_node,'{}','citus_registered','confirmed',
  jsonb_build_object('phase',v_stage,'identity',v_target->'identity','config_index',v_members->'config_index','shard_count',jsonb_array_length(v_after->'shards')));
 step:='metadata_verified';detail:=jsonb_build_object('operation_key',v_key,'node_id',v_node,'state','metadata_verified','replicas_moved',false);RETURN NEXT;
END $fn$;
REVOKE ALL ON FUNCTION shardpg.sync_node_metadata(text,integer) FROM PUBLIC;
