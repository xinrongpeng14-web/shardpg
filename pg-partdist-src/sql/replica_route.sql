-- SQL projections of committed, versioned replica routes. Never voting state.
ALTER TABLE partdist.partition_map ADD COLUMN IF NOT EXISTS replica_generation bigint NOT NULL DEFAULT 0;
ALTER TABLE partdist.partition_map ADD COLUMN IF NOT EXISTS replica_config_index bigint NOT NULL DEFAULT 0;
ALTER TABLE partdist.partition_map ADD COLUMN IF NOT EXISTS replica_config_term bigint NOT NULL DEFAULT 0;
ALTER TABLE partdist.partition_map ADD COLUMN IF NOT EXISTS replica_primary_term bigint NOT NULL DEFAULT 0;

CREATE OR REPLACE FUNCTION partdist.replica_route_evidence(p_group bigint,p_expected_term bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE a jsonb; b jsonb; ident jsonb; lo oid; bound bigint; secondary jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica route evidence requires superuser'; END IF;
 a:=partdist.pg_raft_membership_status(p_group);
 IF a IS NULL OR a->>'role'<>'leader' OR a->>'phase'<>'stable' OR a->>'local_voter'<>'true'
    OR a->>'source'<>'durable_config_journal' OR a->'committed_voters' IS DISTINCT FROM a->'effective_old_voters'
    OR a->'learners' IS DISTINCT FROM a->'effective_learners' OR a->'effective_new_voters'<>'[]'::jsonb
    OR a->'committed_new_voters'<>'[]'::jsonb THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route requires the stable committed data leader configuration';
 END IF;
 -- Promotion uses the same physical verifier before registering its term.
 -- A caller still observing an older primary report cannot publish a route
 -- for this term. Leave I/O and the journal available to promotion.
 IF p_expected_term IS NOT NULL AND (a->>'current_term')::bigint IS DISTINCT FROM p_expected_term THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='current data leader term awaits its control primary report',
   DETAIL=format('group=%s node=%s registered_term=%s data_term=%s',p_group,a->>'local_node',p_expected_term,a->>'current_term'),
   HINT='Keep the source replica and retry the original route after the primary report applies.';
 END IF;
 SELECT local_oid INTO lo FROM partdist.shard_identity WHERE global_shard_id=p_group;
 bound:=partdist.pg_raft_group_committed_plsn(p_group);
 IF lo IS NULL OR bound IS NULL OR partdist.pg_raft_group_local_primary_ready(p_group,lo,bound) IS DISTINCT FROM true THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='data leader physical recovery proof is pending',
   DETAIL='The baseline, complete physical history and unchanged current leader epoch must all be verified. A failed observation does not establish data corruption.',
   HINT='Keep the original replicas and operation; wait for recovery or lock contention to finish, inspect the recovery logs if it persists, then retry the same request.';
 END IF;
 b:=partdist.pg_raft_membership_status(p_group);ident:=partdist.pg_raft_node_identity_status();
 IF b IS NULL OR b->>'role'<>'leader' OR b->>'phase'<>'stable' OR b->>'local_voter'<>'true'
    OR (a - ARRAY['journal_commit_index','last_log_index','last_applied','configuration_snapshot_index','configuration_snapshot_term'])
       IS DISTINCT FROM (b - ARRAY['journal_commit_index','last_log_index','last_applied','configuration_snapshot_index','configuration_snapshot_term'])
    OR ident->>'state'<>'active' OR ident->>'node_id' IS DISTINCT FROM b->>'local_node' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='data term, identity or membership changed while verifying replica route',HINT='Retry after the same membership transition and leader recovery have finished.';
 END IF;
 SELECT coalesce(jsonb_agg(v::integer ORDER BY v::integer),'[]'::jsonb) INTO secondary
 FROM jsonb_array_elements_text(b->'committed_voters') x(v) WHERE v<>b->>'local_node';
 RETURN jsonb_build_object('identity',ident,'physical_plsn',bound,'payload',jsonb_build_object(
  'cluster_uuid',b->'cluster_uuid','partition_id',p_group,'primary_node',(b->>'local_node')::integer,
  'primary_term',(b->>'current_term')::bigint,'secondary_nodes',secondary,
  'config_generation',(b->>'generation')::bigint,'config_index',(b->>'config_index')::bigint,'config_term',(b->>'config_term')::bigint));
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_route_evidence(bigint,bigint) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.replica_route_evidence(p_group bigint)
RETURNS jsonb LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
 SELECT partdist.replica_route_evidence(p_group,NULL::bigint);
$fn$;
REVOKE ALL ON FUNCTION partdist.replica_route_evidence(bigint) FROM PUBLIC;

-- A committed secondary report can precede its primary's report. Retain
-- the entire command locally until the primary projection reaches its term.
CREATE TABLE IF NOT EXISTS partdist.deferred_replica_route (
 partition_id oid NOT NULL, control_index bigint NOT NULL CHECK (control_index>0),
 control_term bigint NOT NULL CHECK (control_term>0), primary_term bigint NOT NULL,
 payload jsonb NOT NULL, PRIMARY KEY (partition_id,control_index)
);
REVOKE ALL ON partdist.deferred_replica_route FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.raft_apply_replica_route(p jsonb,p_log_index bigint,p_log_term bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE g bigint; gen bigint; ci bigint; ct bigint; pt bigint; leader integer; members integer[]; old partdist.partition_map%ROWTYPE;
BEGIN
 IF p_log_index IS NULL OR p_log_term IS NULL OR p_log_index<=0 OR p_log_term<=0 OR p IS NULL OR jsonb_typeof(p) IS DISTINCT FROM 'object'
    OR (SELECT count(*) FROM jsonb_object_keys(p))<>8 OR p->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR NOT(p ?& ARRAY['cluster_uuid','partition_id','primary_node','primary_term','secondary_nodes','config_generation','config_index','config_term'])
    OR jsonb_typeof(p->'secondary_nodes') IS DISTINCT FROM 'array' THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='invalid committed replica-route envelope';
 END IF;
 g:=(p->>'partition_id')::bigint;gen:=(p->>'config_generation')::bigint;ci:=(p->>'config_index')::bigint;ct:=(p->>'config_term')::bigint;
 leader:=(p->>'primary_node')::integer;pt:=(p->>'primary_term')::bigint;
 SELECT coalesce(array_agg(v::integer ORDER BY v::integer),'{}'::integer[]) INTO members FROM jsonb_array_elements_text(p->'secondary_nodes') x(v);
 IF g IS NULL OR g<=0 OR g>4294967295 OR gen IS DISTINCT FROM g+1 OR ci IS NULL OR ci<0 OR ct IS NULL OR ct<0
    OR (ci=0)<>(ct=0) OR pt IS NULL OR pt<=0 OR ct>pt OR leader IS NULL OR leader NOT BETWEEN 1 AND 65534
    OR leader=current_setting('pg_raft.coordinator_node_id')::integer OR cardinality(members)>31
    OR EXISTS(SELECT 1 FROM unnest(members) n WHERE n IS NULL OR n NOT BETWEEN 1 AND 65534 OR n=leader OR n=current_setting('pg_raft.coordinator_node_id')::integer)
    OR cardinality(members)<>(SELECT count(DISTINCT n) FROM unnest(members) n)
    OR NOT EXISTS(SELECT 1 FROM partdist.raft_group_genesis WHERE group_id=g AND generation=gen AND state='allocated') THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='replica-route group generation or configuration is invalid';
 END IF;
 SELECT * INTO old FROM partdist.partition_map WHERE partition_id=g::oid FOR UPDATE;
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route has no applied primary route'; END IF;
 -- A newer leader report owns the route. Delayed old-term reports are no-ops.
 IF old.primary_term>pt THEN RETURN true; END IF;
 IF old.primary_term<pt THEN
  INSERT INTO partdist.deferred_replica_route(partition_id,control_index,control_term,primary_term,payload)
  VALUES (g::oid,p_log_index,p_log_term,pt,p) ON CONFLICT DO NOTHING;
  IF NOT EXISTS(SELECT 1 FROM partdist.deferred_replica_route
                WHERE partition_id=g::oid AND control_index=p_log_index AND control_term=p_log_term AND payload=p) THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='conflicting deferred route at the same control log index';
  END IF;
  RETURN true;
 END IF;
 IF old.primary_node<>leader THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='same primary term has conflicting data leaders';
 END IF;
 IF old.replica_generation<>0 AND old.replica_generation<>gen THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='replica route conflicts with retained group generation';
 END IF;
 IF old.replica_generation=gen AND old.replica_config_index>ci THEN RETURN true; END IF;
 IF old.replica_generation=gen AND old.replica_config_index=ci THEN
  IF old.replica_config_term<>ct OR (old.replica_primary_term=pt AND old.secondary_nodes IS DISTINCT FROM members) THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='same committed configuration has conflicting replica routes';
  END IF;
  IF old.replica_primary_term=pt THEN RETURN true; END IF;
 END IF;
 UPDATE partdist.partition_map SET secondary_nodes=members,replica_generation=gen,
  replica_config_index=ci,replica_config_term=ct,replica_primary_term=pt,updated_at=clock_timestamp() WHERE partition_id=g::oid;
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.raft_apply_replica_route(jsonb,bigint,bigint) FROM PUBLIC;

-- Run in the transaction applying the primary report. Delayed work and the
-- projection roll back together. Reports superseded by a higher primary term
-- pass through the same monotone apply rule as an in-order stale report.
CREATE OR REPLACE FUNCTION partdist.apply_deferred_replica_routes()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $fn$
DECLARE item partdist.deferred_replica_route%ROWTYPE;
BEGIN
 FOR item IN SELECT * FROM partdist.deferred_replica_route
  WHERE partition_id=NEW.partition_id AND primary_term<=NEW.primary_term
  ORDER BY control_index FOR UPDATE LOOP
  IF item.payload->>'partition_id' IS DISTINCT FROM NEW.partition_id::bigint::text
     OR (item.payload->>'primary_term')::bigint IS DISTINCT FROM item.primary_term
     OR (partdist.pg_raft_control_replica_route_proof(item.control_index,item.payload::text)->>'control_term')::bigint
        IS DISTINCT FROM item.control_term THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='deferred replica route conflicts with committed control history';
  END IF;
  PERFORM partdist.raft_apply_replica_route(item.payload,item.control_index,item.control_term);
  DELETE FROM partdist.deferred_replica_route WHERE partition_id=item.partition_id AND control_index=item.control_index;
 END LOOP;
 RETURN NULL;
END $fn$;
REVOKE ALL ON FUNCTION partdist.apply_deferred_replica_routes() FROM PUBLIC;
CREATE OR REPLACE TRIGGER apply_deferred_replica_routes
 AFTER INSERT OR UPDATE OF primary_node,primary_term ON partdist.partition_map
 FOR EACH ROW WHEN (NEW.primary_term>0) EXECUTE FUNCTION partdist.apply_deferred_replica_routes();

-- Confirmation always re-reads exact bytes from the independent RDL through
-- the deduplicating proposer. A SQL intent index is never a commit proof.
CREATE OR REPLACE FUNCTION partdist.replica_route_confirm(p_key text,p_payload jsonb)
RETURNS bigint LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE control_id integer; raw text; idx bigint; item record; applied bigint;
 confirmed boolean; attempt integer; participants integer; cause text;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica route confirmation requires the coordinator superuser';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM partdist.control_proposal_intent WHERE operation_key=p_key
               AND operation_type='OP_PARTITION_SECONDARIES' AND payload=p_payload)
    OR NOT (p_payload ?& ARRAY['config_generation','config_index']) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='versioned replica route intent is unavailable';
 END IF;
 control_id:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
 IF control_id IS NULL OR control_id<=0 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='control leader unavailable; replica route remains pending'; END IF;
 BEGIN
  raw:=partdist.node_exec(control_id,format('SELECT partdist.pg_raft_group_propose(0,''OP_PARTITION_SECONDARIES'',%L)::text',p_payload::text));
 EXCEPTION WHEN OTHERS THEN raw:=NULL;cause:=SQLSTATE||': '||SQLERRM;
 END;
 IF NOT coalesce(raw ~ '^[1-9][0-9]*$',false) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route proposal result is unknown',DETAIL=format('operation=%s reason=%s',p_key,coalesce(cause,raw,'no reply')),
   HINT='Restore connectivity and retry the same group. Exact configuration bytes are deduplicated against committed and pending control RDL; retain the source replica.';
 END IF;
 idx:=raw::bigint;
 PERFORM partdist.control_proposal_observe_remote(p_key,'OP_PARTITION_SECONDARIES',p_payload,idx,false);
 FOR attempt IN 1..30 LOOP
  confirmed:=true;participants:=0;
  FOR item IN SELECT nodename,nodeport FROM pg_dist_node WHERE isactive AND hasmetadata AND noderole='primary' ORDER BY nodeid LOOP
   participants:=participants+1;
   BEGIN
    raw:=partdist.addr_exec(item.nodename,item.nodeport,format(
     'SELECT partdist.pg_raft_membership_status(0)->>''last_applied'' WHERE NOT EXISTS (SELECT 1 FROM partdist.deferred_replica_route WHERE partition_id=%s::oid AND control_index=%s)',
     (p_payload->>'partition_id')::bigint,idx),false);
    applied:=raw::bigint;
   EXCEPTION WHEN OTHERS THEN applied:=NULL;
   END;
   IF applied IS NULL OR applied<idx THEN confirmed:=false; END IF;
  END LOOP;
  confirmed:=confirmed AND participants>0;
  EXIT WHEN confirmed;
  PERFORM pg_sleep(1);
 END LOOP;
 IF NOT confirmed THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route is committed but control application remains pending',
   DETAIL=format('operation=%s control_index=%s',p_key,idx),HINT='Restore the metadata participants and retry. Do not clean the source.';
 END IF;
 RETURN idx;
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_route_confirm(text,jsonb) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_committed_replica_route_index(jsonb)
RETURNS bigint AS '$libdir/pg_raft','pg_raft_committed_replica_route_index'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_committed_replica_route_index(jsonb) FROM PUBLIC;

-- A routing phase after FINAL. Retry uses identical canonical payload and the
-- independent RDL coalesces both committed and pending copies. Losing a reply
-- never means that the original control proposal rolled back.
CREATE OR REPLACE FUNCTION shardpg.sync_replica_route(p_group bigint)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE primary_id integer; primary_epoch bigint; primary_host text; primary_port integer; control_id integer;
 evidence jsonb; identity jsonb; registered jsonb; payload jsonb; ticket jsonb; key text;
 idx bigint; raw text; item record; previous record; observed jsonb; expected jsonb; confirmed boolean; attempt integer;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route reconciliation must connect to the Citus coordinator';
 END IF;
 IF p_group IS NULL OR p_group<=0 OR p_group>4294967295 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='invalid replica-route group ID'; END IF;
 PERFORM pg_advisory_xact_lock(1936748898,(p_group%2147483647)::integer);
 -- A committed historical route remains knowable while the next data leader
 -- is recovering. Save only the index. Current route and application still
 -- require the physical and projection checks below.
 FOR previous IN SELECT pending.operation_key,pending.payload
  FROM partdist.control_proposal_intent pending
  WHERE pending.operation_type='OP_PARTITION_SECONDARIES'
    AND pending.journal_index IS NULL AND NOT pending.applied
    AND pending.payload->>'partition_id'=p_group::text LOOP
  IF previous.operation_key IS DISTINCT FROM format('replica-config:%s:%s',p_group,md5(previous.payload::text))
     OR previous.payload->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid() THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='pending replica route has an inconsistent operation key or cluster identity';
  END IF;
  idx:=partdist.pg_raft_committed_replica_route_index(previous.payload);
  IF idx IS NOT NULL THEN
   PERFORM partdist.control_proposal_observe_remote(previous.operation_key,'OP_PARTITION_SECONDARIES',previous.payload,idx,false);
  END IF;
 END LOOP;
 SELECT m.primary_node,m.primary_term,n.hostname,n.port INTO primary_id,primary_epoch,primary_host,primary_port
 FROM partdist.partition_map m JOIN partdist.node_map n ON n.node_id=m.primary_node
 WHERE m.partition_id=p_group::oid AND n.status='active';
 IF primary_host IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='current primary route and active address are unavailable'; END IF;
 evidence:=partdist.addr_exec(primary_host,primary_port,format('SELECT partdist.replica_route_evidence(%s,%s)::text',p_group,primary_epoch))::jsonb;
 identity:=evidence->'identity';payload:=evidence->'payload';registered:=partdist.pg_raft_registered_node_identity(primary_id);
 IF registered IS NULL OR identity->>'node_id' IS DISTINCT FROM primary_id::text
    OR identity->>'state' IS DISTINCT FROM 'active' OR registered->>'state'<>'active'
    OR identity->>'cluster_uuid' IS DISTINCT FROM registered->>'cluster_uuid'
    OR identity->>'system_identifier' IS DISTINCT FROM registered->>'system_identifier'
    OR identity->>'incarnation' IS DISTINCT FROM registered->>'incarnation'
    OR payload->>'partition_id' IS DISTINCT FROM p_group::text OR payload->>'primary_node' IS DISTINCT FROM primary_id::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route evidence does not match the committed source identity';
 END IF;
 IF (payload->>'primary_term')::bigint IS DISTINCT FROM primary_epoch THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='current data leader term awaits its control primary report',
   HINT='Keep the source replica and retry the original route after the primary report applies.';
 END IF;
 key:=format('replica-config:%s:%s',p_group,md5(payload::text));
 -- A lost reply followed by a real election/configuration change is resolved
 -- by committing and applying the exact older intent first. Old reports are
 -- monotone no-ops; this never asserts that their routes are still current.
 FOR previous IN SELECT pending.* FROM partdist.control_proposal_intent pending
  WHERE pending.operation_type='OP_PARTITION_SECONDARIES' AND NOT pending.applied
    AND pending.payload->>'partition_id'=p_group::text AND pending.operation_key<>key
  ORDER BY pending.created_at LOOP
  IF previous.payload->>'cluster_uuid' IS DISTINCT FROM payload->>'cluster_uuid'
     OR previous.payload->>'config_generation' IS DISTINCT FROM payload->>'config_generation'
     OR NOT(previous.payload ?& ARRAY['config_index','config_term','primary_term'])
     OR (previous.payload->>'config_index')::bigint>(payload->>'config_index')::bigint
     OR (previous.payload->>'primary_term')::bigint>(payload->>'primary_term')::bigint
     OR ((previous.payload->>'config_index')::bigint=(payload->>'config_index')::bigint
         AND (previous.payload->>'primary_term')::bigint=(payload->>'primary_term')::bigint) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='pending route intent is not an older version of the verified configuration',
    DETAIL=format('operation=%s',previous.operation_key),HINT='Preserve both replicas and inspect the original intent and durable membership; do not overwrite the pending request.';
  END IF;
  idx:=partdist.replica_route_confirm(previous.operation_key,previous.payload);
  PERFORM partdist.control_proposal_observe_remote(previous.operation_key,'OP_PARTITION_SECONDARIES',previous.payload,idx,true,
   jsonb_build_object('state','superseded','by_route',payload));
 END LOOP;
 ticket:=partdist.control_proposal_reserve_remote(key,'OP_PARTITION_SECONDARIES',payload);
 idx:=partdist.replica_route_confirm(key,payload);
 expected:=payload - 'cluster_uuid';
 FOR attempt IN 1..30 LOOP
  confirmed:=true;
  FOR item IN SELECT nodename,nodeport FROM pg_dist_node WHERE isactive AND hasmetadata AND noderole='primary' ORDER BY nodeid LOOP
   BEGIN
    raw:=partdist.addr_exec(item.nodename,item.nodeport,format(
     'SELECT jsonb_build_object(''partition_id'',partition_id::bigint,''primary_node'',primary_node,''primary_term'',replica_primary_term,''secondary_nodes'',to_jsonb(secondary_nodes),''config_generation'',replica_generation,''config_index'',replica_config_index,''config_term'',replica_config_term)::text FROM partdist.partition_map WHERE partition_id=%s::oid AND primary_term=replica_primary_term',p_group),false);
    observed:=raw::jsonb;
   EXCEPTION WHEN OTHERS THEN observed:=NULL;
   END;
   IF observed IS DISTINCT FROM expected THEN confirmed:=false; END IF;
  END LOOP;
  EXIT WHEN confirmed;
  PERFORM pg_sleep(1);
 END LOOP;
 IF NOT confirmed THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route is committed but its metadata projections are pending or superseded',
   DETAIL=format('operation=%s control_index=%s',key,idx),HINT='Inspect current data membership, primary term and each metadata-node route. Preserve the source replica and retry; a committed control index alone does not authorize cleanup.';
 END IF;
 -- Configuration/leader must still match after the independent apply work.
 evidence:=partdist.addr_exec(primary_host,primary_port,format('SELECT partdist.replica_route_evidence(%s,%s)::text',p_group,primary_epoch))::jsonb;
 IF evidence->'payload' IS DISTINCT FROM payload THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='data leader or membership changed during replica-route publication';
 END IF;
 PERFORM partdist.control_proposal_observe_remote(key,'OP_PARTITION_SECONDARIES',payload,idx,true,jsonb_build_object('route',payload));
 step:='replica_route_verified';detail:=jsonb_build_object('operation_key',key,'control_index',idx,'route',payload,'source_cleanup_allowed',false);RETURN NEXT;
END $fn$;
REVOKE ALL ON FUNCTION shardpg.sync_replica_route(bigint) FROM PUBLIC;
