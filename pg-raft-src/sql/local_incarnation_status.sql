-- Local durable-file evidence only. It cannot authorize admission or voting.
-- Apply in an independent metadata-only connection on each existing database
-- after installing the matching pg_raft binary, with
-- PGOPTIONS='-c citus.enable_ddl_propagation=off'.
CREATE OR REPLACE FUNCTION partdist.pg_raft_local_incarnation_status(p_group_id bigint)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_local_incarnation_status'
LANGUAGE C STRICT STABLE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_local_incarnation_status(bigint) FROM PUBLIC;
