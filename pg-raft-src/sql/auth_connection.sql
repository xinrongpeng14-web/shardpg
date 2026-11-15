-- Observe only this backend's PostgreSQL authentication facts. A successful
-- observation is neither node authorization nor a fresh control-leader proof.
CREATE OR REPLACE FUNCTION partdist.pg_raft_connection_auth_observation()
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_connection_auth_observation'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_connection_auth_observation() FROM PUBLIC;
