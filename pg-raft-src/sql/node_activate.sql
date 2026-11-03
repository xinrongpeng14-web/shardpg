BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_activate_node_identity(integer,text,uuid,uuid)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_activate_node_identity'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_activate_node_identity(integer,text,uuid,uuid) FROM PUBLIC;
COMMIT;
