BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_node_retirement_status()
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_node_retirement_status'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_node_retirement_status() FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_retire_removed(uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_control_retire_removed'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_retire_removed(uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_retire_node_identity(integer,text,uuid,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_retire_node_identity'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_retire_node_identity(integer,text,uuid,uuid) FROM PUBLIC;
COMMIT;
