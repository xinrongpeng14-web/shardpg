-- Expected-term retry: positive means committed; zero means unconfirmed.
-- This NOOP barrier does not grant membership or prove fresh quorum liveness.
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_term_barrier(bigint)
RETURNS bigint AS '$libdir/pg_raft', 'pg_raft_control_term_barrier'
LANGUAGE C VOLATILE STRICT PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_term_barrier(bigint) FROM PUBLIC;
