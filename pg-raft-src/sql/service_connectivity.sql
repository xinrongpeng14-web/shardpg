BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_service_connectivity()
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_service_connectivity'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_service_connectivity() FROM PUBLIC;
COMMIT;
