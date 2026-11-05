BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
-- Install only with the matching binary and explicitly initialized local identity.
CREATE OR REPLACE FUNCTION partdist.pg_raft_node_identity_status()
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_node_identity_status'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_node_identity_status() FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_registered_node_identity(integer)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_registered_node_identity'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_registered_node_identity(integer) FROM PUBLIC;
COMMIT;
