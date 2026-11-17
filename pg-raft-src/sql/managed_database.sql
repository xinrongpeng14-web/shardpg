-- Matching binary required on every control voter. This is initial metadata
-- enrollment, not existing-data upgrade, worker activation or data readiness.
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_database_format(
 p_config_index bigint,p_config_term bigint,p_postmaster_start timestamptz,p_enable boolean)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_control_database_format'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.pg_raft_database_bind_probe(p_request uuid,p_database uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_database_bind_probe'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.pg_raft_database_bind_probe_end(p_request uuid)
RETURNS void AS '$libdir/pg_raft','pg_raft_database_bind_probe_end'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_bind_database(p_node integer,p_database uuid,p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_control_bind_database'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_database_format(bigint,bigint,timestamptz,boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_database_bind_probe(uuid,uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_database_bind_probe_end(uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_bind_database(integer,uuid,uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_database_binding(p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_database_binding'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_database_binding(uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_catchup(p_node integer)
RETURNS bigint AS '$libdir/pg_raft','pg_raft_control_catchup'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_catchup(integer) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_recovery_database_binding()
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_recovery_database_binding'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_recovery_database_binding() FROM PUBLIC;
-- Exact native DB_BIND/RLI identity classification used by Citus itself.
-- This observation never authorizes a creation task or grants disabled mode.
CREATE OR REPLACE FUNCTION partdist.pg_raft_citus_database_state(oid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_citus_database_state'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_citus_database_state(oid) FROM PUBLIC;
