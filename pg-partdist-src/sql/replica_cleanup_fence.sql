-- An immutable coordinator intent is only the retry identity. The actual
-- fence is a BEGIN/RELEASE in the retained data RDL, enforced by the same
-- state machine that accepts or rejects membership changes.
CREATE TABLE IF NOT EXISTS partdist.replica_cleanup_fence_intent (
 operation_key text NOT NULL REFERENCES partdist.scale_operation(operation_key),
 group_id bigint NOT NULL, removal_request uuid NOT NULL,
 payload text NOT NULL, route_payload jsonb NOT NULL,
 route_index bigint NOT NULL CHECK(route_index>0),
 route_term bigint NOT NULL CHECK(route_term>0),
 evidence jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(operation_key,group_id), UNIQUE(group_id,removal_request), UNIQUE(group_id,payload)
);
REVOKE ALL ON partdist.replica_cleanup_fence_intent FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_control_replica_route_proof(bigint,text)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_control_replica_route_proof'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_cleanup_fence_propose(bigint,text,boolean)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_cleanup_fence_propose'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_replica_route_proof(bigint,text),
 partdist.pg_raft_group_cleanup_fence_propose(bigint,text,boolean) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_cleanup_fence_prepare(p_key text,p_group bigint,p_removal uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE saved partdist.replica_cleanup_fence_intent%ROWTYPE;
 op partdist.scale_operation%ROWTYPE; observed jsonb; source_identity jsonb; route_json jsonb;
 route_row partdist.partition_map%ROWTYPE; intent partdist.control_proposal_intent%ROWTYPE;
 route_proof jsonb; control_leader integer; request_payload text; route_key text; publication jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id')
    OR current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='cleanup fence intent requires the durable coordinator';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 IF op.operation_kind<>'move_replica' OR p_group<>ALL(op.shard_ids)
    OR NOT EXISTS(SELECT 1 FROM partdist.scale_operation_change WHERE operation_key=p_key
       AND group_id=p_group AND change_action='member_remove' AND change_id=p_removal) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup fence does not name the original migration and removal';
 END IF;
 SELECT * INTO saved FROM partdist.replica_cleanup_fence_intent WHERE operation_key=p_key AND group_id=p_group;
 IF FOUND THEN
  IF saved.removal_request<>p_removal THEN
   RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='cleanup retry differs from the original immutable removal';
  END IF;
  RETURN to_jsonb(saved);
 END IF;
 observed:=partdist.replica_move_cleanup_evidence(p_key,p_group,p_removal);
 source_identity:=partdist.pg_raft_registered_node_identity(op.source_node);
 IF source_identity->>'state' IS DISTINCT FROM 'active' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup source incarnation is not active';
 END IF;
 SELECT * INTO STRICT route_row FROM partdist.partition_map WHERE partition_id=p_group::oid;
 route_json:=jsonb_build_object('cluster_uuid',partdist.pg_raft_cluster_uuid(),
  'partition_id',p_group,'primary_node',route_row.primary_node,'primary_term',route_row.primary_term,
  'secondary_nodes',to_jsonb(route_row.secondary_nodes),'config_generation',route_row.replica_generation,
  'config_index',route_row.replica_config_index,'config_term',route_row.replica_config_term);
 route_key:=format('replica-config:%s:%s',p_group,md5(route_json::text));
 SELECT * INTO intent FROM partdist.control_proposal_intent WHERE operation_key=route_key;
 IF NOT FOUND OR intent.applied IS NOT TRUE THEN
  -- An election can advance the primary term after switch-replica published
  -- its route. Obtain a new control-log receipt for the exact live route.
  -- The normal publisher checks the data leader, voters and projections.
  publication:=partdist.node_exec(current_setting('pg_raft.coordinator_node_id')::integer,
   format('SELECT detail FROM shardpg.sync_replica_route(%s)',p_group))::jsonb;
  IF publication->>'operation_key' IS DISTINCT FROM route_key OR publication->'route' IS DISTINCT FROM route_json THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route changed while reserving the cleanup fence',
    DETAIL=format('group=%s expected_route_key=%s observed_route_key=%s',p_group,route_key,publication->>'operation_key'),
    HINT='Retry the same cleanup operation after the data leader and routing projections agree.';
  END IF;
  SELECT * INTO intent FROM partdist.control_proposal_intent WHERE operation_key=route_key;
 END IF;
 IF intent.operation_type IS DISTINCT FROM 'OP_PARTITION_SECONDARIES' OR intent.payload IS DISTINCT FROM route_json
    OR intent.applied IS NOT TRUE OR coalesce(intent.journal_index,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup is waiting for the exact applied replica-route receipt',
   DETAIL=format('group=%s route_key=%s',p_group,route_key),
   HINT='Keep both replicas and retry the same cleanup operation after the control group applies this route.';
 END IF;
 control_leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
 route_proof:=partdist.node_exec(control_leader,format(
  'SELECT partdist.pg_raft_control_replica_route_proof(%s,%L)::text',intent.journal_index,route_json::text))::jsonb;
 IF route_proof->>'state' IS DISTINCT FROM 'committed_replica_route'
    OR route_proof->>'control_index' IS DISTINCT FROM intent.journal_index::text
    OR (route_proof->>'control_term')::bigint<=0
    OR observed->>'generation' IS DISTINCT FROM route_row.replica_generation::text
    OR observed->>'config_index' IS DISTINCT FROM route_row.replica_config_index::text
    OR observed->>'config_term' IS DISTINCT FROM route_row.replica_config_term::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup membership or committed route changed before fence reservation';
 END IF;
 request_payload:=format('"F1:B:%s:%s:%s:%s:%s:%s:%s:%s:%s:%s"',
  replace(p_removal::text,'-',''),replace(source_identity->>'incarnation','-',''),
  replace(observed->'target_identity'->>'incarnation','-',''),op.source_node,op.target_node,
  route_row.replica_generation,route_row.replica_config_index,route_row.replica_config_term,
  intent.journal_index,(route_proof->>'control_term')::bigint);
 observed:=observed||jsonb_build_object('source_identity',source_identity);
 PERFORM set_config('synchronous_commit','on',true);
 INSERT INTO partdist.replica_cleanup_fence_intent(operation_key,group_id,removal_request,payload,
  route_payload,route_index,route_term,evidence) VALUES(p_key,p_group,p_removal,request_payload,
  route_json,intent.journal_index,(route_proof->>'control_term')::bigint,observed) ON CONFLICT DO NOTHING;
 SELECT * INTO STRICT saved FROM partdist.replica_cleanup_fence_intent WHERE operation_key=p_key AND group_id=p_group;
 IF saved.payload IS DISTINCT FROM request_payload OR saved.route_payload IS DISTINCT FROM route_json THEN
  RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='concurrent cleanup reservation differs from the original immutable request';
 END IF;
 RETURN to_jsonb(saved);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_cleanup_fence_prepare(text,bigint,uuid) FROM PUBLIC;

-- Called through an independent fixed coordinator RPC by the native issuer.
-- The request row and a SQL-visible log index alone are never sufficient.
CREATE OR REPLACE FUNCTION partdist.replica_cleanup_fence_authority(p_group bigint,p_payload text,p_release boolean)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE saved partdist.replica_cleanup_fence_intent%ROWTYPE; observed jsonb; proof jsonb;
 control_leader integer; source_identity jsonb; target_identity jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id')
    OR current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='cleanup fence authority requires the durable coordinator';
 END IF;
 SELECT * INTO STRICT saved FROM partdist.replica_cleanup_fence_intent
  WHERE group_id=p_group AND payload=p_payload;
 source_identity:=partdist.pg_raft_registered_node_identity((saved.evidence->>'source_node')::integer);
 target_identity:=partdist.pg_raft_registered_node_identity((saved.evidence->>'target_node')::integer);
 IF source_identity->>'state' IS DISTINCT FROM 'active' OR target_identity->>'state' IS DISTINCT FROM 'active'
    OR source_identity->>'incarnation' IS DISTINCT FROM saved.evidence->'source_identity'->>'incarnation'
    OR target_identity->>'incarnation' IS DISTINCT FROM saved.evidence->'target_identity'->>'incarnation' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup fence source or target incarnation changed';
 END IF;
 control_leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
 proof:=partdist.node_exec(control_leader,format(
  'SELECT partdist.pg_raft_control_replica_route_proof(%s,%L)::text',saved.route_index,saved.route_payload::text))::jsonb;
 IF proof->>'state' IS DISTINCT FROM 'committed_replica_route'
    OR proof->>'control_index' IS DISTINCT FROM saved.route_index::text
    OR proof->>'control_term' IS DISTINCT FROM saved.route_term::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup fence has no exact committed control route';
 END IF;
 IF p_release THEN
  -- This re-enters the source's idempotent C endpoint and verifies both its
  -- durable retirement/physical absence and independently committed PG DROP
  -- receipt before retaining that receipt at the coordinator. No timer or
  -- local SQL intent can authorize RELEASE.
  observed:=partdist.replica_move_record_cleanup(saved.operation_key,p_group);
  RETURN observed->>'operation_key'=saved.operation_key AND observed->>'group_id'=p_group::text
     AND observed->'receipt'->>'removal_request'=saved.removal_request::text;
 END IF;
 observed:=partdist.replica_move_cleanup_evidence(saved.operation_key,p_group,saved.removal_request);
 RETURN observed->>'source_node'=saved.evidence->>'source_node'
    AND observed->>'target_node'=saved.evidence->>'target_node'
    AND observed->>'generation'=saved.evidence->>'generation'
    AND observed->>'config_index'=saved.evidence->>'config_index'
    AND observed->>'config_term'=saved.evidence->>'config_term';
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_cleanup_fence_authority(bigint,text,boolean) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_cleanup_fence_current(p_key text,p_group bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE saved partdist.replica_cleanup_fence_intent%ROWTYPE; leader integer; proof jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='cleanup fence observation requires the coordinator';
 END IF;
 SELECT * INTO STRICT saved FROM partdist.replica_cleanup_fence_intent WHERE operation_key=p_key AND group_id=p_group;
 leader:=partdist.group_leader_now(p_group,ARRAY[(saved.evidence->>'target_node')::integer]);
 proof:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_cleanup_fence_status(%s,%L)::text',p_group,saved.payload))::jsonb;
 IF proof->>'state' IS DISTINCT FROM 'fenced' OR (proof->>'begin_index')::bigint<=0
    OR (proof->>'begin_index')::bigint>(proof->>'commit_index')::bigint THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source deletion awaits its committed unreleased data-group cleanup fence',
   DETAIL=format('operation=%s group=%s observation=%s',p_key,p_group,proof),
   HINT='Preserve source storage and retry the original cleanup request; do not replace its UUID.';
 END IF;
 RETURN proof||jsonb_build_object('payload',saved.payload,'request_id',saved.removal_request,
  'source_node',saved.evidence->'source_node','target_node',saved.evidence->'target_node',
  'generation',saved.evidence->'generation','config_index',saved.evidence->'config_index',
  'config_term',saved.evidence->'config_term','route_index',saved.route_index,'route_term',saved.route_term);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_cleanup_fence_current(text,bigint) FROM PUBLIC;
