-- Fixed local extension definitions after matching binaries are installed.
BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_data_prefix_evidence(p_group_id bigint, p_target integer, p_invitation uuid)
RETURNS bytea AS '$libdir/pg_raft', 'pg_raft_data_prefix_evidence'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_data_prefix_evidence(bigint,integer,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_data_prefix_evidence(bigint,integer,uuid) IS
'Exact committed retained data-log prefix for the latest learner invitation, bound to group generation/source/target/current term. Includes captured ParWAL bytes only; not PG WAL or a physical snapshot. Does not activate target storage or grant voting rights. Maximum 16 MiB and 65536 entries.';
CREATE OR REPLACE FUNCTION partdist.pg_raft_data_state_snapshot(bigint, uuid)
RETURNS bytea AS '$libdir/pg_raft','pg_raft_data_state_snapshot'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_data_state_snapshot(bigint, uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_activate_data_snapshot(bytea)
RETURNS bigint AS '$libdir/pg_raft','pg_raft_activate_data_snapshot'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_activate_data_snapshot(bytea) FROM PUBLIC;
COMMIT;
