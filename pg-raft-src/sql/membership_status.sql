-- Explicit installation on an existing schema after the matching binary is installed.
-- This is diagnostic only and does not enable membership changes.
CREATE OR REPLACE FUNCTION partdist.pg_raft_membership_status(p_group_id bigint)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_membership_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_membership_status(bigint) FROM PUBLIC;
