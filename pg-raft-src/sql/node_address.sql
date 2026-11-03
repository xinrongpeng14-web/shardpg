BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_register_node_address(integer,text,uuid,text,integer,uuid)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_register_node_address'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_register_node_address(integer,text,uuid,text,integer,uuid) FROM PUBLIC;
COMMIT;
