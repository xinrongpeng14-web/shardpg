-- An observation of the coordinator's durable management journal. This does
-- not contact replicas, recover a Raft group, or authorize the next operation.
-- In particular it remains usable while business transactions are unresolved.
CREATE OR REPLACE FUNCTION partdist.scale_operation_status(p_key text)
RETURNS jsonb LANGUAGE plpgsql STABLE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; changes jsonb; events jsonb; restarts jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT coalesce(citus_is_coordinator(),false)
    OR current_setting('pg_raft.node_id',true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id',true)
    OR (SELECT count(*) FROM pg_dist_local_group WHERE groupid=0)<>1 THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='operation status requires the coordinator superuser',
   HINT='Connect to the Citus coordinator management endpoint; the command may run on any management machine.';
 END IF;
 IF p_key IS NULL OR length(p_key) NOT BETWEEN 1 AND 256 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='operation status requires the original operation key (1 to 256 characters)';
 END IF;
 SELECT * INTO op FROM partdist.scale_operation WHERE operation_key=p_key;
 IF NOT FOUND THEN
  RETURN jsonb_build_object('version',1,'state','not_observed','operation_key',p_key,
   'scope','coordinator_management_journal','current_consensus_checked',false,
   'source_cleanup_authorized',false,'operation',NULL,'changes','[]'::jsonb,
   'recent_events','[]'::jsonb,'restart_observations','[]'::jsonb);
 END IF;
 SELECT coalesce(jsonb_agg(to_jsonb(c) ORDER BY c.group_id,c.change_action),'[]'::jsonb)
  INTO changes FROM partdist.scale_operation_change c WHERE c.operation_key=p_key;
 SELECT coalesce(jsonb_agg(to_jsonb(e) ORDER BY e.event_id DESC),'[]'::jsonb)
  INTO events FROM (SELECT * FROM partdist.scale_operation_event WHERE operation_key=p_key
                    ORDER BY event_id DESC LIMIT 20) e;
 SELECT coalesce(jsonb_agg(jsonb_build_object('group_id',r.group_id,'target_node',r.target_node,
  'state',r.state,'created_at',r.created_at,'updated_at',r.updated_at,
  'pre_postmaster_start_time',r.pre_observation->'postmaster_start_time',
  'post_postmaster_start_time',r.post_observation->'postmaster_start_time') ORDER BY r.group_id),'[]'::jsonb)
  INTO restarts FROM partdist.replica_restart_evidence r WHERE r.operation_key=p_key;
 RETURN jsonb_build_object('version',1,'state','recorded','operation_key',p_key,
  'scope','coordinator_management_journal','current_consensus_checked',false,
  'source_cleanup_authorized',false,'operation',to_jsonb(op),'changes',changes,
  'recent_events',events,'restart_observations',restarts);
END $fn$;
REVOKE ALL ON FUNCTION partdist.scale_operation_status(text) FROM PUBLIC;
