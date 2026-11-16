-- Install with the matching binary on every control voter and data worker.
-- History publication is metadata only; staging grants no physical CREATE,
-- data-group membership, write/read service or replica-cleanup permission.
CREATE OR REPLACE FUNCTION partdist.pg_raft_local_history_probe(p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_local_history_probe'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_anchor_local_history(p_node integer,p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_control_anchor_local_history'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_stage_allocated(p_group bigint,p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_stage_allocated'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_local_history_probe(uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_anchor_local_history(integer,uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_stage_allocated(bigint,uuid) FROM PUBLIC;
