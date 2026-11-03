-- Install with the matching binary. This discovers existing, authorized
-- local replica slots; the result is not voter admission or data readiness.
CREATE OR REPLACE FUNCTION partdist.pg_raft_restore_local_replicas()
RETURNS integer AS '$libdir/pg_raft', 'pg_raft_restore_local_replicas'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_restore_local_replicas() FROM PUBLIC;
