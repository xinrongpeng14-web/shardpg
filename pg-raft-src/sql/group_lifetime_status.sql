-- Read-only lifetime diagnostics, installed with the matching binary.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_lifetime_status(bigint)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_lifetime_status'
LANGUAGE C VOLATILE STRICT PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_lifetime_status(bigint) FROM PUBLIC;
