-- Complete node inventory from one verified committed identity prefix.
CREATE OR REPLACE FUNCTION partdist.pg_raft_registered_node_identities()
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_registered_node_identities'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_registered_node_identities() FROM PUBLIC;
