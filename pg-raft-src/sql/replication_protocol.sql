-- Install only with the matching pg_raft binary on each participating node.
CREATE OR REPLACE FUNCTION partdist.pg_raft_replication_protocol()
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_replication_protocol'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_replication_protocol() FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_local_history_observation(p_sequence bigint DEFAULT NULL)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_local_history_observation'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_local_history_observation(bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_verify_committed_parwal(
 p_partition oid, p_plsn bigint, p_orig_lsn pg_lsn, p_rmid integer, p_info integer,
 p_flags integer, p_gxid bigint, p_data bytea)
RETURNS bigint AS '$libdir/pg_raft', 'pg_raft_verify_committed_parwal'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_verify_committed_parwal(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea) FROM PUBLIC;

-- Diagnostic/controlled-upgrade endpoints; no endpoint authorizes source
-- deletion until the full cross-group protocol has been implemented.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_cleanup_fence_status(p_group_id bigint, p_request text)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_cleanup_fence_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_cleanup_fence_status(bigint,text) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_cleanup_fence_capability(
 p_group_id bigint, p_generation bigint, p_config_index bigint,
 p_config_term bigint, p_postmaster_start timestamptz, p_enable boolean)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_cleanup_fence_capability'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_cleanup_fence_capability(bigint,bigint,bigint,bigint,timestamptz,boolean) FROM PUBLIC;
-- Local durable format marker only; it does not authorize a DTX driver.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_dtx_driver_capability(
 p_group_id bigint, p_generation bigint, p_config_index bigint,
 p_config_term bigint, p_postmaster_start timestamptz)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_dtx_driver_capability'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_dtx_driver_capability(bigint,bigint,bigint,bigint,timestamptz) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_anchor_capability(
 p_config_index bigint, p_config_term bigint, p_postmaster_start timestamptz, p_enable boolean)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_control_anchor_capability'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_anchor_capability(bigint,bigint,timestamptz,boolean) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_cleanup_fence_voters(p_group_id bigint)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_cleanup_fence_voters'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_cleanup_fence_voters(bigint) FROM PUBLIC;
