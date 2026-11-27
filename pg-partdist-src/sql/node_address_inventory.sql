-- Rebuild only the address projection from verified committed identities.
-- Control replay can revisit old OP_NODE_STATUS entries. A later local-only
-- registration/removal must not be lost on restart or on learner catch-up.
-- This grants no vote, data-group admission, route or cleanup permission.
CREATE OR REPLACE FUNCTION partdist.reconcile_node_address_inventory()
RETURNS integer LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE item jsonb; inventory jsonb; members jsonb; old partdist.node_map%ROWTYPE;
 node integer; host text; endpoint_port integer; changed integer:=0; affected integer;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='address inventory recovery requires the internal administrator';
 END IF;
 inventory:=partdist.pg_raft_registered_node_identities();
 members:=partdist.pg_raft_membership_status(0);
 FOR item IN SELECT value FROM jsonb_array_elements(inventory) LOOP
  node:=(item->>'node_id')::integer;host:=item->>'hostname';endpoint_port:=(item->>'port')::integer;
  -- Certificate members acquire their endpoints through explicit committed
  -- address registration. No invented host or fallback topology is allowed.
  IF item->>'state'='staging' OR (item->>'state'='active' AND
     (coalesce(host,'')='' OR coalesce(endpoint_port,0)=0)) THEN CONTINUE; END IF;
  SELECT * INTO old FROM partdist.node_map WHERE node_id=node;
  IF FOUND AND item->>'state'='active' AND
     (old.hostname IS DISTINCT FROM host OR old.port IS DISTINCT FROM endpoint_port) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node %s address projection conflicts with its committed identity',node),
    HINT='Retain the mapping and identity history; do not overwrite an endpoint belonging to a different node.';
  END IF;
  IF item->>'state'='active' THEN
   IF EXISTS(SELECT FROM partdist.node_map WHERE node_id<>node AND hostname=host AND port=endpoint_port) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='committed endpoint is projected under a different node number';
   END IF;
   INSERT INTO partdist.node_map(node_id,hostname,port,status,last_heartbeat)
    VALUES(node,host,endpoint_port,'active',clock_timestamp()) ON CONFLICT(node_id) DO NOTHING;
   GET DIAGNOSTICS affected=ROW_COUNT;changed:=changed+affected;
  ELSIF item->>'state'='retired' THEN
   -- Retirement is irreversible for this incarnation. Preserve an address
   -- while metadata removal is incomplete, but never advertise it as active.
   UPDATE partdist.node_map SET status='down' WHERE node_id=node AND status<>'down';
   GET DIAGNOSTICS affected=ROW_COUNT;changed:=changed+affected;
   IF members->>'phase'='stable'
      AND NOT(members->'committed_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'learners' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_old_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_new_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_learners' @> to_jsonb(ARRAY[node]))
      AND NOT EXISTS(SELECT FROM pg_dist_node WHERE nodename=host AND nodeport=endpoint_port)
      AND NOT EXISTS(SELECT FROM partdist.partition_map WHERE primary_node=node OR node=ANY(secondary_nodes)) THEN
    DELETE FROM partdist.node_map WHERE node_id=node AND hostname=host AND port=endpoint_port;
    GET DIAGNOSTICS affected=ROW_COUNT;changed:=changed+affected;
   END IF;
  ELSE
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='unknown committed node identity state';
  END IF;
 END LOOP;
 IF changed>0 THEN PERFORM partdist.pg_partdist_cache_invalidate(); END IF;
 RETURN changed;
END $fn$;
REVOKE ALL ON FUNCTION partdist.reconcile_node_address_inventory() FROM PUBLIC;
