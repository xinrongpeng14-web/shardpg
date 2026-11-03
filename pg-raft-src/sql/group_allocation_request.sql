-- Install only with a matching pg_raft binary on an existing cluster.
-- Invoke request on the current control leader as a standalone statement.
-- Retry with the same UUID. Call status separately on the intended worker;
-- only committed_projected there is local allocation proof for bootstrap.
CREATE OR REPLACE FUNCTION partdist.pg_raft_request_group_allocation(
    p_group_id bigint, p_placement_node integer, p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_request_group_allocation'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_allocation_status(
    p_group_id bigint, p_placement_node integer, p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_allocation_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_request_group_allocation(bigint,integer,uuid),
              partdist.pg_raft_group_allocation_status(bigint,integer,uuid) FROM PUBLIC;
