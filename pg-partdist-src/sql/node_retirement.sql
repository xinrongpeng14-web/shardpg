-- A diagnostic inventory, never a voting or deletion permit. The C control
-- endpoint separately verifies committed membership and the exact identity.
CREATE OR REPLACE FUNCTION partdist.node_retirement_storage_status()
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false AS $fn$
DECLARE receipt record; current_identity jsonb; path text; objects jsonb;
 blockers jsonb:='[]';
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node retirement storage inspection requires superuser';
 END IF;
 IF current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on'
    OR current_setting('shardpg.first_shard_coordinator')<>'on' THEN
  blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','configuration',
   'fsync',current_setting('fsync'),'full_page_writes',current_setting('full_page_writes'),
   'first_shard_coordinator',current_setting('shardpg.first_shard_coordinator')));
 END IF;
 SELECT coalesce(jsonb_agg(gid),'[]') INTO objects FROM pg_prepared_xacts;
 IF objects<>'[]' OR partdist.dtx_pending_count()<>0 THEN
  blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','transactions','prepared',objects,'vacu_pending',partdist.dtx_pending_count()));
 END IF;
 SELECT coalesce(jsonb_agg(to_jsonb(t)),'[]') INTO objects FROM partdist.dtx_coord_tx t;
 IF objects<>'[]' THEN
  blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','coordinator_transactions','objects',objects));
 END IF;
 SELECT coalesce(jsonb_agg(jsonb_build_object('group_id',global_shard_id,'local_oid',local_oid)),'[]') INTO objects FROM partdist.shard_identity;
 IF objects<>'[]' THEN blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','shard_identities','objects',objects)); END IF;
 SELECT coalesce(jsonb_agg(to_jsonb(m)),'[]') INTO objects FROM partdist.follower_partition_map m;
 IF objects<>'[]' THEN blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','follower_mappings','objects',objects)); END IF;
 SELECT coalesce(jsonb_agg(group_id),'[]') INTO objects FROM (
  SELECT group_id FROM partdist.raft_group WHERE group_id>0
  UNION SELECT group_id FROM partdist.pg_raft_group_status() WHERE group_id>0
 ) actual_groups;
 IF objects<>'[]' THEN blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','live_data_groups','objects',objects)); END IF;
 SELECT coalesce(jsonb_agg(to_jsonb(r)),'[]') INTO objects FROM partdist.replay_status() r;
 IF objects<>'[]' THEN blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','replay_slots','objects',objects)); END IF;
 SELECT coalesce(jsonb_agg(jsonb_build_object('group_id',s.shardid,'relation',physical.oid::regclass::text)),'[]') INTO objects
  FROM pg_dist_shard s JOIN pg_class logical ON logical.oid=s.logicalrelid
  CROSS JOIN LATERAL (SELECT parse_ident(shard_name(s.logicalrelid,s.shardid),true) parts) name
  JOIN pg_class physical ON physical.relnamespace=logical.relnamespace
   AND physical.relname=name.parts[array_length(name.parts,1)];
 IF objects<>'[]' THEN blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','physical_shard_tables','objects',objects)); END IF;
 FOR receipt IN SELECT * FROM partdist.replica_cleanup_receipt LOOP
  current_identity:=partdist.pg_raft_local_incarnation_status(receipt.group_id);
  IF current_identity IS DISTINCT FROM receipt.local_incarnation
     OR current_identity->>'state' IS DISTINCT FROM 'retired'
     OR EXISTS(SELECT 1 FROM pg_class WHERE oid=receipt.local_oid)
     OR partdist.pg_raft_group_lifetime_status(receipt.group_id)->>'present' IS DISTINCT FROM 'false'
     OR (pg_stat_file('pg_parwal/'||receipt.local_oid::text||'/retired_storage',true)).size IS NULL THEN
   blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','cleanup_receipt_conflict',
    'group_id',receipt.group_id,'operation_key',receipt.operation_key,'local_oid',receipt.local_oid,'actual_incarnation',current_identity));
  END IF;
 END LOOP;
 -- Retired history is required for replay rejection and may remain on disk.
 -- Only the original immutable cleanup receipt explains that history.
 FOR path IN SELECT f FROM pg_ls_dir('pg_parwal',true,false) f WHERE f ~ '^[0-9]+$' LOOP
  IF NOT EXISTS(SELECT 1 FROM partdist.replica_cleanup_receipt WHERE local_oid::text=path) THEN
   blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','unexplained_parwal','path','pg_parwal/'||path));
  END IF;
 END LOOP;
 FOR path IN SELECT f FROM pg_ls_dir('.') f WHERE f ~ '^pg_raft_(hardstate|durable_log)[.][1-9][0-9]*$' LOOP
  IF NOT EXISTS(SELECT 1 FROM partdist.replica_cleanup_receipt
      WHERE group_id::text=regexp_replace(path,'^pg_raft_(hardstate|durable_log)[.]','')) THEN
   blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','unexplained_raft_history','path',path));
  END IF;
 END LOOP;
 RETURN jsonb_build_object('idle',blockers='[]'::jsonb,'node_id',current_setting('pg_raft.node_id')::integer,
  'blockers',blockers,'history_retained',true,
  'repair','Resume original migration/cleanup requests, resolve pending transactions, and retain retired history. Do not delete files or manufacture receipts.');
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_retirement_storage_status() FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.node_retirement_storage_idle()
RETURNS boolean LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
 SELECT (partdist.node_retirement_storage_status()->>'idle')::boolean;
$fn$;
REVOKE ALL ON FUNCTION partdist.node_retirement_storage_idle() FROM PUBLIC;
